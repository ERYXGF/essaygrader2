"""Main pipeline controller.

Flow:  PDFs in input/essays/  +  the recruitment list export
         →  Claude grading  →  plagiarism screen  →  embargo  →  Excel report

Run `python src/main.py` to process everything, or scope a rubric-driven
regrade to particular roles with `--roles TRI`. New and edited submissions are
always graded regardless of the scope — see grading_cache.classify().

`--dry-run` reports what would be graded, and why, without spending anything.
Worth doing before any rubric, model *or extractor* change. Reuse is keyed on
the submitted file's bytes and on a fingerprint of the rubric and model, so
editing any of those invalidates grades — and on a 154-essay corpus that is the
difference between a free run and an expensive one.
"""

import argparse
import sys
from collections import Counter
from pathlib import Path
from typing import Optional, Set

from campaign import active_campaign, fy_for_date, looks_stale
from pdf_loader import load_essays
from essay_grader import grade_essays, DEFAULT_MODEL, _load_grading_prompt
from grading_cache import (
    load_cache,
    save_cache,
    fingerprint,
    rubric_version,
    record_grade,
    classify,
    partition,
    merge_and_update,
    campaign_of,
    stale_keys,
    stale_extractions,
    GRADE_REASONS,
    INCREMENTAL_REASONS,
    REASON_CHANGED,
    REASON_NEW,
    REASON_REEXTRACTED,
    REASON_LABELS,
)
from plagiarism_checker import check_plagiarism, apply_plagiarism_overrides
from recruitment_list import (
    load_report as load_recruitment_list,
    submitted_dates,
    submitted_for,
    campaign_of_application,
    double_applications,
    closed_on,
    was_rejected,
    application_history,
    find_export,
    rows_for,
    DEFAULT_LIST_DIR,
)
from embargo import find_embargoes, embargo_for, describe as describe_embargo, EMBARGO_MONTHS
from report_writer import write_report


def _print_breakdown(counts, grade_label: str, reuse_label: str) -> None:
    """Prints the counts-by-reason for a set of classified essays.

    Shared by the dry run and the run confirmation on purpose: the confirmation
    has to show exactly what the dry run promised, and one piece of code is the
    only way that stays true. The reasons matter as much as the total — "4" and
    "154" are the difference between an incremental run and a full regrade, and
    the count alone cannot tell you which you are about to pay for.
    """
    total = sum(counts[r] for r in GRADE_REASONS)
    print(f"   {grade_label} {total}:")
    for reason in GRADE_REASONS:
        if counts[reason]:
            print(f"      {counts[reason]:4d}  {REASON_LABELS[reason]}")
    print(f"   {reuse_label} {sum(counts.values()) - total}:")
    for reason, count in counts.items():
        if reason not in GRADE_REASONS and count:
            print(f"      {count:4d}  {REASON_LABELS[reason]}")


def _confirm_grading(
    classified: list, assume_yes: bool = False, scope: Optional[str] = None
) -> list:
    """Asks before spending, and returns the essays to grade.

    Returns every essay to grade, only the new/changed ones, or an empty list
    to cancel the run. A rubric change silently marks every cached grade stale,
    so an unscoped run can turn into a full regrade without anyone deciding to
    pay for one; this is where that decision gets made.

    The "only new/changed" option is offered only when there is something to
    skip. Where all the work is new it would be a choice between a thing and
    itself.

    `scope` ("all" or "new") makes that same decision non-interactively — the
    web UI's confirm step already asked, off its own preview() of this same
    classification, so this must not ask again on stdin.

    A non-interactive run proceeds with everything, as it always did — blocking
    a scripted run on a prompt nobody can answer would be worse than the problem
    this solves.
    """
    to_grade = [e for e, r in classified if r in GRADE_REASONS]
    if not to_grade or assume_yes:
        return to_grade

    if scope in ("all", "new"):
        incremental = [e for e, r in classified if r in INCREMENTAL_REASONS]
        if scope == "new" and 0 < len(incremental) < len(to_grade):
            return incremental
        return to_grade

    if not sys.stdin.isatty():
        print("   (not a terminal — proceeding without confirmation)")
        return to_grade

    incremental = [e for e, r in classified if r in INCREMENTAL_REASONS]
    counts = Counter(reason for _, reason in classified)

    print()
    print(f"❓ About to grade {len(to_grade)} essay(s):")
    for reason in GRADE_REASONS:
        if counts[reason]:
            print(f"      {counts[reason]:4d}  {REASON_LABELS[reason]}")
    print()
    print(f"   [y] grade all {len(to_grade)}")
    can_narrow = 0 < len(incremental) < len(to_grade)
    if can_narrow:
        print(
            f"   [o] only the {len(incremental)} new/changed — "
            f"skip the rubric regrade"
        )
    print("   [n] cancel")

    while True:
        try:
            answer = input("> ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            print()
            return []
        if answer in ("y", "yes"):
            return to_grade
        if answer in ("n", "no"):
            return []
        if can_narrow and answer in ("o", "only"):
            return incremental
        print("   Please answer " + ("y, o or n." if can_narrow else "y or n."))


def _dry_run_data(
    essays: list, cache: dict, current_prompt_hash: str, roles, campaign: str = "",
) -> dict:
    """Classifies essays and tallies the result, without printing or grading.

    Shared by the CLI's --dry-run report and the web preview endpoint, so
    neither can promise something classify() would not actually do.
    """
    classified = classify(essays, cache, current_prompt_hash, roles, campaign)
    counts = Counter(reason for _, reason in classified)
    would_grade = sum(counts[r] for r in GRADE_REASONS)
    incremental = sum(counts[r] for r in INCREMENTAL_REASONS)
    other_campaigns = 0
    if campaign:
        other_campaigns = sum(
            1 for e in cache.get("candidates", {}).values()
            if campaign_of(e) != campaign
        )
    return {
        "classified": classified,
        "counts": counts,
        "would_grade_total": would_grade,
        "incremental_total": incremental,
        # Offered only when there's something to skip — see _confirm_grading.
        "can_narrow": 0 < incremental < would_grade,
        # Resubmissions bypass --roles, so callers name them rather than count.
        "changed_candidates": [e for e, r in classified if r == REASON_CHANGED],
        "other_campaigns_excluded": other_campaigns,
    }


def _report_dry_run(
    essays: list, cache: dict, current_prompt_hash: str, version: str, roles,
    campaign: str = "",
) -> None:
    """Prints what a real run would grade, and why, without grading anything.

    Reads the same classify() the real run uses, so the report cannot drift
    from what would actually happen.
    """
    data = _dry_run_data(essays, cache, current_prompt_hash, roles, campaign)
    counts = data["counts"]
    would_grade = data["would_grade_total"]

    print()
    print("🔎 Dry run — nothing will be graded, no API calls made")
    print(f"   Rubric: {version or '(unversioned)'}")
    if campaign:
        other = data["other_campaigns_excluded"]
        print(f"   Campaign: {campaign}" + (
            f" ({other} cached grade(s) from earlier campaigns excluded)"
            if other else ""
        ))
    if roles is not None:
        print(f"   Regrade scoped to: {', '.join(sorted(roles))}")
    print()
    _print_breakdown(counts, "Would grade", "Would reuse")

    changed = data["changed_candidates"]
    if changed:
        print()
        print(
            f"   ⚠ {len(changed)} candidate(s) submitted a different file since "
            f"their last grade. This ignores --roles:"
        )
        for essay in changed:
            print(f"      {essay['candidate_number']}|{essay['role']}")

    _warn_stale_extractions(essays, cache, campaign)

    print()
    print(f"   → {would_grade} API call(s) if run for real. Nothing was spent.")


def preview(
    roles: Optional[Set[str]] = None,
    fy: Optional[str] = None,
    recruitment_list: Optional[str] = None,
) -> dict:
    """Structured counterpart to --dry-run, for a caller that isn't a terminal.

    Mirrors run_pipeline's own setup (paths, campaign, essays, recruitment
    list, cache, fingerprint) so what it promises can't drift from what a real
    run — kicked off right after, on the strength of this preview — would
    actually do. Raises the same FileNotFoundError/ValueError load_essays()
    does on a missing or malformed input/essays/, exactly as the CLI does.
    """
    base_dir = Path(__file__).resolve().parent.parent
    essays_dir = base_dir / "input" / "essays"
    output_dir = base_dir / "output"
    cache_file = output_dir / "grading_cache.json"

    override = (fy or "").strip().upper()
    campaign = override or active_campaign()
    source = "--fy" if override else "config/campaign.txt"

    essays = load_essays(str(essays_dir))

    applications = None
    recruitment_info = {"found": False, "filename": None, "skipped_rows": 0}
    try:
        list_file = Path(recruitment_list) if recruitment_list else find_export()
        applications, skipped = load_recruitment_list(list_file)
        recruitment_info = {
            "found": True, "filename": list_file.name, "skipped_rows": skipped,
        }
    except FileNotFoundError:
        pass

    essays, excluded = _check_campaign_membership(essays, campaign, applications)

    cache = load_cache(str(cache_file))
    prompt_text = _load_grading_prompt()
    current_prompt_hash = fingerprint(prompt_text, DEFAULT_MODEL)
    version = rubric_version(prompt_text)

    data = _dry_run_data(essays, cache, current_prompt_hash, roles, campaign)
    counts = data["counts"]

    return {
        "campaign": campaign,
        "campaign_source": source,
        "looks_stale": looks_stale(campaign),
        "rubric_version": version or "",
        "counts": [
            {"reason": reason, "label": REASON_LABELS[reason], "count": counts[reason]}
            for reason in list(GRADE_REASONS)
            + [r for r in REASON_LABELS if r not in GRADE_REASONS]
            if counts[reason]
        ],
        "would_grade_total": data["would_grade_total"],
        "incremental_total": data["incremental_total"],
        "can_narrow": data["can_narrow"],
        "changed_candidates": [
            f"{e['candidate_number']}|{e['role']}" for e in data["changed_candidates"]
        ],
        "stale_extractions": [
            f"{e['candidate_number']}|{e['role']}"
            for e in stale_extractions(essays, cache, campaign)
        ],
        "excluded_other_campaign": [
            {
                "candidate_number": essay["candidate_number"],
                "role": essay["role"],
                "belongs_to": found,
            }
            for essay, found in excluded
        ],
        "recruitment_list": recruitment_info,
    }


def _warn_stale_extractions(essays: list, cache: dict, campaign: str = "") -> None:
    """Warns when extraction drifted but EXTRACTOR_VERSION was not bumped.

    Grades are keyed on the file, so this costs nothing — which is the point.
    But it means the stored grades were produced from different text than we
    read today, and staying silent about that would trade a cost surprise for
    a correctness one.
    """
    drifted = stale_extractions(essays, cache, campaign)
    if not drifted:
        return
    print()
    print(
        f"   ⚠ {len(drifted)} file(s) now extract differently than when they "
        f"were graded, but EXTRACTOR_VERSION was not bumped, so their grades "
        f"will NOT refresh. Bump it in text_extractors.py if the new "
        f"extraction is better:"
    )
    for essay in drifted[:10]:
        print(f"      {essay['candidate_number']}|{essay['role']}")
    if len(drifted) > 10:
        print(f"      ... and {len(drifted) - 10} more")


# The Embargo column is a plain verdict so downstream automation can filter on
# it without parsing prose; Embargo Detail carries the reasoning for humans.
# Splitting them also retires the last place where a blank cell had to be read
# as "checked and clear" — the verdict now says so in as many words.
EMBARGO_YES = "YES"
EMBARGO_NO = "NO"
EMBARGO_UNKNOWN = "UNKNOWN"

NOT_CHECKED = "recruitment list missing — embargo not checked"
NOT_LISTED = "not in recruitment list"


def _load_applications(list_path) -> Optional[list]:
    """Reads the recruitment list once, for the embargo and the dates alike.

    Returns None when the export is absent, which callers treat as "cannot be
    checked" rather than as "nothing found".
    """
    try:
        # An explicit path wins; otherwise the newest dated export in input/.
        list_file = Path(list_path) if list_path else find_export()
        applications, skipped = load_recruitment_list(list_file)
    except FileNotFoundError as missing:
        print(
            f"   ⚠ {missing} The {EMBARGO_MONTHS}-month re-application embargo "
            f"was NOT checked, and no submission dates are available."
        )
        return None

    print(f"   ✓ Recruitment list: {list_file.name}")
    if skipped:
        # These rows carry no staff number or no readable date, so they cannot
        # place an application in time. Say so — a silently dropped row is a
        # candidate who could clear the embargo when they should not.
        print(f"   ⚠ {skipped} recruitment list row(s) skipped (no staff number or date)")
    return applications


def _check_campaign_membership(
    essays: list, campaign: str, applications: Optional[list]
) -> tuple:
    """Splits essays into those belonging to this campaign and those that don't.

    The campaign is declared in config/campaign.txt, never read off the files,
    but every PDF in input/essays/ is loaded regardless. Run --fy FY26 with last
    year's folder still full of FY27 submissions and every one of them looks
    like a new FY26 candidate: graded at full price, filed under the wrong
    campaign, and thereafter appearing in History as a returning applicant.

    The export says which campaign each application belongs to, so that mistake
    is checkable rather than merely regrettable. Candidates absent from the
    export are kept — absence is not evidence — and so is everything when there
    is no export at all.

    Returns (kept, excluded); excluded entries carry the campaign they really
    belong to.
    """
    if not applications:
        return essays, []

    campaigns_by_staff = {}
    for application in applications:
        campaigns_by_staff.setdefault(application.staff_number, set()).add(
            campaign_of_application(application)
        )

    kept, excluded = [], []
    for essay in essays:
        found = campaigns_by_staff.get(str(essay.get("candidate_number", "")))
        if not found or campaign in found:
            kept.append(essay)
        else:
            excluded.append((essay, sorted(found)))
    return kept, excluded


def _report_excluded(excluded: list, campaign: str) -> None:
    """Names every essay left out because it belongs to another campaign."""
    if not excluded:
        return
    print(
        f"   ⚠ {len(excluded)} essay(s) in the folder belong to another "
        f"campaign, not {campaign}, and are left out of this run:"
    )
    for essay, found in excluded[:10]:
        print(
            f"      {essay['candidate_number']}|{essay['role']} "
            f"→ {', '.join(found)}"
        )
    if len(excluded) > 10:
        print(f"      ... and {len(excluded) - 10} more")
    print(
        f"      Grading them would file them under {campaign} and cost a call "
        f"each. Move them out of input/essays/, or run the campaign they "
        f"belong to."
    )


def _apply_submission_dates(rows: list, applications: Optional[list]) -> None:
    """Annotates rows with the date their application arrived, in place.

    Each row supplies its own campaign, so this works for a Summary row (one
    campaign) and a History row (any campaign) without distinction. A date that
    cannot be resolved is left blank rather than approximated.
    """
    if not applications:
        for row in rows:
            row.setdefault("submitted", "")
        return

    dates = submitted_dates(applications)
    for row in rows:
        found = submitted_for(
            dates,
            str(row.get("candidate_number", "")),
            row.get("campaign", ""),
            row.get("Role", row.get("role", "")),
        )
        # A real date object, not a formatted string: the report_writer gives
        # it a display format, and Excel then sorts and filters it as a date.
        # As text, '02 Jul' would sort above '29 Jun'.
        row["submitted"] = found or ""


def _apply_embargoes(results: list, campaign: str, applications: Optional[list]) -> None:
    """Annotates each result with its re-application embargo status, in place.

    A blank cell must mean "checked, and clear" — never "not checked". Any
    candidate we could not judge is therefore marked explicitly, because a
    blank in a workbook that circulates would be read as a clean bill of
    health, which is exactly the mistake this column exists to prevent.
    """
    if applications is None:
        for result in results:
            result["embargo"] = EMBARGO_UNKNOWN
            result["embargo_detail"] = NOT_CHECKED
        return

    embargoes = find_embargoes(applications, campaign)
    listed = {a.staff_number for a in applications}

    flagged = unlisted = 0
    for result in results:
        number = str(result.get("candidate_number", ""))
        embargo = embargo_for(embargoes, number, str(result.get("job_number") or ""))
        if embargo is not None:
            result["embargo"] = EMBARGO_YES
            result["embargo_detail"] = describe_embargo(embargo)
            flagged += 1
        elif number in listed:
            result["embargo"] = EMBARGO_NO
            result["embargo_detail"] = ""  # the verdict already says it
        else:
            result["embargo"] = EMBARGO_UNKNOWN
            result["embargo_detail"] = NOT_LISTED
            unlisted += 1

    print(
        f"   ✓ Embargo check ({EMBARGO_MONTHS} months, any role): "
        f"{flagged} flagged, {len(results) - flagged - unlisted} clear, "
        f"{unlisted} not in the list"
    )
    if unlisted:
        print(
            "     Candidates absent from the list cannot be checked — the "
            "export may predate their application."
        )


def _apply_double_applications(
    results: list, campaign: str, applications: Optional[list]
) -> None:
    """Annotates each result with Double Application YES/NO and a detail
    naming the other application(s) and what became of them, in place.

    Judged from the List (`recruitment_list.double_applications`): another
    application by the same person in this financial year, or one in a
    neighbouring year that was live at the same time — kept as history once
    either is rejected, approved or on hold. Looked up per job number, falling back to the person
    when the row's Job Number join failed. Where the List can't answer — no
    List at all, or the candidate isn't in it — the row is left unannotated
    and report_writer falls back to counting the report's own rows, so the
    column is never left unjudged.
    """
    if applications is None:
        return

    doubles = double_applications(applications, campaign)
    listed = {a.staff_number for a in applications}

    flagged = 0
    for result in results:
        number = str(result.get("candidate_number", ""))
        if number not in listed:
            continue
        job_number = str(result.get("job_number") or "")
        if job_number:
            others = doubles.get((number, job_number), [])
        else:
            others = [o for (staff, _), os_ in doubles.items() if staff == number for o in os_]
        # Dedupe while keeping order: the fallback can see one application
        # from several of this person's rows.
        others = list({id(o): o for o in others}.values())
        result["double_application"] = "YES" if others else "NO"
        result["double_application_detail"] = "; ".join(
            _describe_other_application(o) for o in others
        )
        flagged += bool(others)

    print(f"   ✓ Double application check: {flagged} flagged")


def _describe_other_application(other) -> str:
    """One entry of Double Application Detail: the other application, and
    whether it is still open or how it closed."""
    label = (
        f"{other.role or 'unknown role'}"
        + (f" job {other.job_number}" if other.job_number else "")
        + f" ({campaign_of_application(other)}, submitted "
        f"{other.submitted_at.strftime('%d %b %Y')}"
    )
    closed = closed_on(other)
    if closed is None:
        return (
            f"Also open: {label}, "
            f"interview: {other.interview_decision or 'not recorded'})"
        )
    if other.invited_to_interview == "NO":
        outcome = "not taken to interview"
    elif was_rejected(other) and closed[1] == "interview":
        outcome = f"rejected at interview on {closed[0].strftime('%d %b %Y')}"
    elif was_rejected(other):
        outcome = "rejected (no interview date recorded)"
    elif "APPROVED" in (other.final_approval, other.final_idp_approval):
        outcome = "approved"
    else:
        outcome = "on hold"
    return f"Also applied: {label}) — {outcome}"


# Match Status values for the Job Number join. MATCHED is the only success;
# every other value names exactly why the join failed, so a reviewer never
# has to guess what an unresolved row means. A result is never dropped from
# the report because of any of these — see _apply_job_numbers.
MATCH_STATUS_MATCHED = "MATCHED"
MATCH_NO_MATCHING_ROW = "NO MATCHING ROW"
MATCH_MULTIPLE_MATCHING_ROWS = "MULTIPLE MATCHING ROWS"
MATCH_ROLE_MISMATCH = "ROLE MISMATCH"
MATCH_STAFF_NOT_IN_LIST = "STAFF NUMBER NOT IN LIST"
MATCH_FY_AMBIGUOUS = "NO JOB NUMBER IN FILENAME AND FY AMBIGUOUS"

# The four ways the join can fail, in the order they're reported.
_MATCH_FAILURE_REASONS = (
    MATCH_STAFF_NOT_IN_LIST,
    MATCH_ROLE_MISMATCH,
    MATCH_NO_MATCHING_ROW,
    MATCH_MULTIPLE_MATCHING_ROWS,
    MATCH_FY_AMBIGUOUS,
)


def _resolve_job_number(result: dict, campaign: str, applications: Optional[list]) -> tuple:
    """Looks up one result's Job Number against the Master List.

    Returns (job_number, match_status, considered). `considered` is the
    List row(s) this lookup treated as candidates for this file — the
    `job_matches` or `role_matches` list below, whichever branch ran (empty
    when there was nothing to search). It exists so a List row that some
    essay file at least *considered* — even if the outcome wasn't a clean
    MATCHED — is never mistaken for a row with no assignment file on
    record at all; see `_unclaimed_applications`.

    A job number already on the result (parsed straight from a new-style
    filename — see pdf_loader) is cross-checked against the List rather
    than trusted blindly, so a mistyped role on an otherwise-correct
    filename is still caught as ROLE MISMATCH instead of silently passing
    through.

    See the "New task: replace the Job Number ambiguous-flag with a full
    Match Status column" section of the plan for the worked-through
    scenarios behind each branch.
    """
    role = result.get("Role", result.get("role", ""))
    number = str(result.get("candidate_number", ""))
    filename_job_number = result.get("job_number", "")

    candidate_rows = rows_for(applications or [], number, campaign)
    if not candidate_rows:
        return "", MATCH_STAFF_NOT_IN_LIST, []

    if filename_job_number:
        job_matches = [a for a in candidate_rows if a.job_number == filename_job_number]
        if not job_matches:
            return "", MATCH_NO_MATCHING_ROW, []
        if len(job_matches) > 1:
            return "", MATCH_MULTIPLE_MATCHING_ROWS, job_matches
        if job_matches[0].role != role:
            return "", MATCH_ROLE_MISMATCH, job_matches
        return filename_job_number, MATCH_STATUS_MATCHED, job_matches

    role_matches = [a for a in candidate_rows if a.role == role]
    if not role_matches:
        return "", MATCH_ROLE_MISMATCH, []
    if len(role_matches) > 1:
        return "", MATCH_FY_AMBIGUOUS, role_matches
    return role_matches[0].job_number, MATCH_STATUS_MATCHED, role_matches


def _apply_job_numbers(results: list, campaign: str, applications: Optional[list]) -> set:
    """Resolves the Job Number and Match Status for every result, in place.

    Every result gets a row in the report regardless of outcome — this
    function only annotates `results`, it never filters it, so a file whose
    join fails still carries its full grading results through to the
    Summary sheet for a human to attach to the right application by hand.

    Returns the id()s of every List row any essay file considered a
    candidate match, MATCHED or not — the input `_unclaimed_applications`
    needs to find List rows no essay file ever touched at all.
    """
    counts = Counter()
    unmatched = []
    referenced_ids = set()

    for result in results:
        job_number, status, considered = _resolve_job_number(result, campaign, applications)
        result["job_number"] = job_number
        result["match_status"] = status
        counts[status] += 1
        if status != MATCH_STATUS_MATCHED:
            unmatched.append((result.get("source_file", ""), status))
        referenced_ids.update(id(a) for a in considered)

    total = len(results)
    matched = counts[MATCH_STATUS_MATCHED]
    print(f"   ✓ Job Number match: {matched} of {total} matched")
    for reason in _MATCH_FAILURE_REASONS:
        print(f"     {reason}: {counts[reason]}")
    if unmatched:
        print("   Unmatched files:")
        for filename, status in unmatched:
            print(f"     - {filename}: {status}")

    return referenced_ids


def _unclaimed_applications(
    applications: Optional[list], campaign: str, referenced_ids: set
) -> list:
    """List rows in this campaign that no essay file ever considered a match.

    Distinct from an unmatched *file* (Match Status on the Summary sheet):
    this is the opposite direction — a List row, e.g. one entered manually
    with no written assignment ever submitted for it, that no essay file's
    Job Number resolution ever looked at. A row an essay file considered
    but couldn't cleanly resolve (ROLE MISMATCH, MULTIPLE MATCHING ROWS,
    NO JOB NUMBER IN FILENAME AND FY AMBIGUOUS) is not "no assignment" —
    some file plausibly belongs to it — so those stay out of this list via
    `referenced_ids` (see `_apply_job_numbers`).
    """
    if not applications:
        return []

    rows = [
        {
            "candidate_number": a.staff_number,
            "campaign": campaign,
            "role": a.role,
            "job_number": a.job_number,
            "submitted": a.submitted_at,
            "interview_decision": a.interview_decision,
            "final_approval": a.final_approval,
        }
        for a in applications
        if campaign_of_application(a) == campaign and id(a) not in referenced_ids
    ]
    rows.sort(key=lambda r: (r["candidate_number"], r["role"]))
    return rows


def run_pipeline(
    roles: Optional[Set[str]] = None,
    dry_run: bool = False,
    report_only: bool = False,
    fy: Optional[str] = None,
    recruitment_list: Optional[str] = None,
    assume_yes: bool = False,
    grade_scope: Optional[str] = None,
) -> None:
    # ============================================================
    # PATHS  (project root = parent of src/)
    # ============================================================
    base_dir = Path(__file__).resolve().parent.parent

    essays_dir = base_dir / "input" / "essays"

    output_dir = base_dir / "output"
    output_dir.mkdir(parents=True, exist_ok=True)

    cache_file = output_dir / "grading_cache.json"

    print("🚀 Pipeline starting...")

    # The campaign governs what lands in the report, so state it every run —
    # this banner is the safeguard against the setting being silently wrong.
    override = (fy or "").strip().upper()
    campaign = override or active_campaign()
    source = "--fy" if override else "config/campaign.txt"
    print(f"📅 Campaign: {campaign}   (from {source})")
    if looks_stale(campaign):
        print(
            f"   ⚠ Today falls in {fy_for_date()}, but the campaign is set to "
            f"{campaign}. Edit config/campaign.txt when the new campaign starts."
        )

    # One report per campaign, so running FY26 does not overwrite FY27's.
    report_file = output_dir / f"ai_essay_grading_report_{campaign}.xlsx"

    # ============================================================
    # STEP 1 — LOAD ESSAYS FROM PDFs
    # ============================================================
    print(f"📄 Loading essays from {essays_dir}...")
    essays = load_essays(str(essays_dir))
    print(f"   ✓ Loaded {len(essays)} essay(s)")

    # The recruitment list is read once here and serves everything that needs
    # it: this guard, the embargo, the Submitted column and the History sheet.
    applications = _load_applications(recruitment_list)

    # Leave out submissions belonging to another campaign, before anything is
    # classified or graded. The folder is not campaign-aware; the export is.
    essays, excluded = _check_campaign_membership(essays, campaign, applications)
    _report_excluded(excluded, campaign)

    # ============================================================
    # STEP 2 — CLAUDE GRADING (incremental — cached grades reused)
    # ============================================================
    # Only new or changed essays are graded. If the rubric changed, the whole
    # cache is stale and everything would be regraded — which is why the run
    # asks before spending, rather than discovering it on the invoice.
    cache = load_cache(str(cache_file))
    # Fingerprint covers the rubric AND the model — a grade is only reusable
    # when both are unchanged.
    prompt_text = _load_grading_prompt()
    current_prompt_hash = fingerprint(prompt_text, DEFAULT_MODEL)
    version = rubric_version(prompt_text)

    # Return before grade_essays — the only place spend occurs. Essays are
    # still loaded above, because extraction is what produces the hashes the
    # report is about.
    if dry_run:
        _report_dry_run(
            essays, cache, current_prompt_hash, version, roles, campaign
        )
        return

    if report_only:
        # Rebuild the workbook from what is already cached. Skips grading
        # entirely — the point is to pick up report changes without paying to
        # regrade answers whose criteria have not changed.
        print(
            "📄 Report-only: rebuilding from cached grades. Nothing is graded; "
            "the plagiarism screen still runs (a few calls at most)."
        )
        to_grade, reused = [], []
        # An essay with no usable grade cannot appear in a report built from
        # the cache. Only a missing or superseded grade counts here — a grade
        # under an older rubric is exactly what this mode is for reusing, so
        # it is not "ungraded".
        ungraded = [
            essay
            for essay, reason in classify(
                essays, cache, current_prompt_hash, roles, campaign
            )
            if reason in INCREMENTAL_REASONS
        ]
        if ungraded:
            print(
                f"   ⚠ {len(ungraded)} essay(s) have no usable grade and are "
                f"left out of the report. Run without --report-only to grade them:"
            )
            for essay in ungraded[:10]:
                print(f"      {essay['candidate_number']}|{essay['role']}")
            if len(ungraded) > 10:
                print(f"      ... and {len(ungraded) - 10} more")
    else:
        classified = classify(essays, cache, current_prompt_hash, roles, campaign)
        to_grade = [e for e, r in classified if r in GRADE_REASONS]
        print(
            f"🗃️  Reusing {len(classified) - len(to_grade)} cached grade(s); "
            f"grading {len(to_grade)} new/changed essay(s)"
        )
    _warn_stale_extractions(essays, cache, campaign)
    if roles is not None:
        # A scoped run must say plainly what it left behind, or a reviewer has
        # no way to know the report mixes rubrics.
        left = len(stale_keys(cache, current_prompt_hash, campaign)) - len(to_grade)
        print(
            f"   ⚠ Regrade scoped to {', '.join(sorted(roles))} — "
            f"{max(left, 0)} grade(s) from an older rubric left untouched"
        )

    if to_grade:
        # The last point at which this run is still free.
        to_grade = _confirm_grading(classified, assume_yes, grade_scope)
        if not to_grade:
            print("   ✋ Cancelled — nothing was graded, no report written.")
            return

    if to_grade:
        print("📤 Sending essays to Claude...")

        def _persist(essay: dict, result: dict) -> None:
            """Save each grade the moment it lands.

            A full cold run takes hours; without this, one rate-limit error
            near the end would throw away every grade before it.
            """
            record_grade(
                cache, essay, result, current_prompt_hash, version, campaign
            )
            save_cache(str(cache_file), cache)

        new_results = grade_essays(to_grade, on_result=_persist)
    else:
        print("   ✓ Nothing to grade — all essays served from cache")
        new_results = []

    graded = list(zip(to_grade, new_results))
    results, plagiarism_essays = merge_and_update(
        cache, essays, graded, current_prompt_hash, version, campaign
    )
    save_cache(str(cache_file), cache)

    other_campaigns = len(cache["candidates"]) - len(results)
    if other_campaigns > 0:
        # A short report is otherwise alarming; say why it is short.
        print(
            f"   ℹ {other_campaigns} grade(s) from earlier campaigns excluded "
            f"(still in the cache; report them with --fy)"
        )

    if not results:
        raise ValueError("No results available (no essays graded or cached)")

    # ============================================================
    # STEP 3 — PLAGIARISM SCREEN
    # ============================================================
    # Runs across the full corpus (folder + cached essays), not just the new
    # ones. Cheap lexical screen over every pair; only flagged pairs go to
    # Claude. High-risk matches downgrade 'Priority Interview' to 'Maybe'.
    print("🔍 Screening essay pairs for plagiarism...")
    similarity_pairs = check_plagiarism(plagiarism_essays)
    apply_plagiarism_overrides(results, similarity_pairs)
    print(f"   ✓ {len(similarity_pairs)} pair(s) flagged for review")

    # ============================================================
    # STEP 4 — RE-APPLICATION EMBARGO AND SUBMISSION DATES
    # ============================================================
    # Reported, never enforced: the row is graded and written either way, and a
    # human decides what the flag is worth. Reuses the applications loaded at
    # the top of the run.
    print("📋 Checking the re-application embargo...")
    # Job numbers first: the embargo and double-application flags are keyed
    # per job, so a row must know its job before either is judged.
    referenced_ids = _apply_job_numbers(results, campaign, applications)
    _apply_embargoes(results, campaign, applications)
    _apply_double_applications(results, campaign, applications)
    _apply_submission_dates(results, applications)

    # List rows no essay file's Job Number resolution ever considered — e.g.
    # one entered manually with no written assignment ever submitted for it.
    # See _unclaimed_applications for how this differs from an unmatched file.
    unclaimed_applications = _unclaimed_applications(applications, campaign, referenced_ids)
    if unclaimed_applications:
        print(
            f"   ⚠ {len(unclaimed_applications)} List row(s) have no "
            f"assignment file on record:"
        )
        for row in unclaimed_applications:
            print(
                f"     - {row['candidate_number']} / {row['role']} / "
                f"job #{row['job_number']}"
            )

    # The cross-FY view, built from the recruitment list rather than the
    # cache: the List records every application there has ever been, so this
    # survives a cache rebuild, which a cache-derived history would not.
    candidate_history = application_history(
        applications or [], {r.get("candidate_number") for r in results}
    )

    # ============================================================
    # STEP 5 — REPORT GENERATION
    # ============================================================
    print("📝 Writing Excel report...")
    write_report(
        results=results,
        output_path=str(report_file),
        similarity_pairs=similarity_pairs,
        history=candidate_history,
        campaign=campaign,
        unmatched_applications=unclaimed_applications,
    )

    # ============================================================
    # DONE
    # ============================================================
    print("✅ Pipeline complete!")
    print(f"📄 Report saved at: {report_file}")

def _parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--roles",
        default=None,
        help=(
            "Comma-separated roles (e.g. TRI or TRI,TFO) to regrade when the "
            "rubric has changed. New and edited submissions are always graded "
            "whatever their role. Omit to regrade every stale grade."
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help=(
            "Report what would be graded and why, then exit without calling "
            "the API. Use before any rubric or extractor change to see what it "
            "will cost."
        ),
    )
    parser.add_argument(
        "--report-only",
        action="store_true",
        help=(
            "Rebuild the Excel report from cached grades without grading "
            "anything. Use to pick up report changes without paying to regrade "
            "answers whose criteria have not changed. Still runs the plagiarism "
            "screen, which the Similarity sheet needs."
        ),
    )
    parser.add_argument(
        "--fy",
        default=None,
        help=(
            "Report on a specific campaign, e.g. FY26, overriding "
            "config/campaign.txt for this run. Earlier campaigns stay in the "
            "cache, so a past year's report can be regenerated at any time."
        ),
    )
    parser.add_argument(
        "-y", "--yes",
        action="store_true",
        help=(
            "Grade without asking for confirmation. A run normally shows how "
            "many essays it is about to grade, and why, and waits for you — "
            "a rubric change quietly makes every cached grade stale, so an "
            "ordinary run can become a full regrade nobody chose to pay for. "
            "Use this in scripts."
        ),
    )
    parser.add_argument(
        "--grade-scope",
        choices=("all", "new"),
        default=None,
        help=(
            "Answers the run confirmation non-interactively: 'all' grades "
            "everything due, 'new' grades only the new/changed essays (falling "
            "back to 'all' when there's nothing to narrow). Used by the web "
            "UI, which already showed the same breakdown --dry-run would and "
            "asked."
        ),
    )
    parser.add_argument(
        "--recruitment-list",
        default=None,
        help=(
            "Path to the Instructor Recruitment Master List CSV export, which "
            "supplies the true submission dates the re-application embargo is "
            "measured from. Defaults to the newest "
            f"Recruitment_Export_<date>.csv in {DEFAULT_LIST_DIR}. Without it "
            "the embargo cannot be checked and every row says so."
        ),
    )
    return parser.parse_args(argv)


def parse_roles(raw: Optional[str]) -> Optional[Set[str]]:
    """Comma-separated roles, e.g. 'TRI,TFO TRI', to the set classify() expects.

    Shared by the CLI's own --roles flag and the web layer, so a role string
    typed into a browser and one typed on the command line can't drift apart.
    """
    if not raw:
        return None
    return {r.strip().upper() for r in raw.split(",") if r.strip()}


if __name__ == "__main__":
    args = _parse_args()
    run_pipeline(
        roles=parse_roles(args.roles),
        dry_run=args.dry_run,
        report_only=args.report_only,
        fy=args.fy,
        recruitment_list=args.recruitment_list,
        assume_yes=args.yes,
        grade_scope=args.grade_scope,
    )
