"""Reads the Instructor Recruitment Master List export.

This is the second input to the pipeline, alongside the written assignments.
It is a CSV export of a Microsoft List, backed up nightly, and it holds one row
per application **across all campaigns** — which is what makes the re-application
embargo computable at all.

Seven columns are read: **`Created`** (the submission date), **`FINANCIALYEAR`**
(the campaign the application belongs to, declared rather than inferred), and
two outcome pairs — **interview decision** / **final approval**, and the IDP
stage's own **IDP sim decision** / **final IDP approval** — which the History
sheet shows so a returning candidate's previous outcome sits beside their
current one, and which the embargo (`embargo.py`) uses to decide whether a
prior application was actually rejected. All four are reported verbatim and
never interpreted — the live export carries PENDING and HOLD as well as
YES/NO, so nothing may treat a non-YES as a NO. **`JOB NUMBER applied for`**
distinguishes two applications by the same person for the same role, used to
back-fill the Job Number column for a written assignment whose own filename
doesn't carry one (see `rows_for`, `main._apply_job_numbers`). `role` rides
along for reporting; everything else is ignored.

The file is opened read-only and never written to — every output of this
pipeline goes to the Excel workbook.

Why this file matters more than the PDFs
----------------------------------------
The PDFs cannot tell us when a candidate applied. Their filesystem mtime is
reset by copying, and their internal PDF `CreationDate` records when the
*document was authored*, not when it was submitted — a candidate reusing an old
document would look like an older applicant than they are. The List's `Created`
column is the real submission timestamp, so it is the only trustworthy basis for
a date-sensitive rule.

Two export shapes, one loader
-----------------------------
The List can be exported two ways and both are in use, so both are read:

  - The **friendly** export, whose headers are the display names, decorative
    emoji and all ('🔴 INTERVIEW DECISION 🔴'), with UK dates ('01/04/2026 11:56').
  - The **OData** export straight from SharePoint, whose headers are internal
    names with escapes ('Staff_x0020_Number'), whose dates are ISO 8601 UTC
    ('2026-06-04T13:26:07Z'), and whose choice fields arrive as JSON:
    '{"@odata.type":"...","Id":2,"Value":"LTC"}'.

Headers are therefore decoded (`_x0020_` → space) and then normalised — emoji
and punctuation stripped, whitespace collapsed, lowercased — so both shapes
resolve to the same key. Values are unwrapped from the JSON envelope where
present. Matching on the normalised name rather than on column position also
means the loader survives columns being added, removed or reordered, which the
two exports already disagree about.

Only `Created` and `Staff Number` are required. Everything else is optional and
absent values become empty strings, so a List that gains or loses a workflow
column keeps loading.
"""

import csv
import datetime as dt
import json
import re
from pathlib import Path
from typing import Dict, List, NamedTuple, Optional, Tuple

from campaign import fy_for_date

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_LIST_DIR = BASE_DIR.parent / "input"

# The nightly backup is named for the day it was taken:
# 'Recruitment_Export_2026-08-06.csv'. Matched case-insensitively, since the
# export's capitalisation is not ours to rely on.
EXPORT_GLOB = "[Rr]ecruitment_[Ee]xport_*.csv"
EXPORT_DATE = re.compile(r"(\d{4})[-_]?(\d{2})[-_]?(\d{2})")

# Accepted as a fallback for anyone who renamed their export by hand.
FALLBACK_NAME = "recruitment_list.csv"


def find_export(directory: Optional[Path] = None) -> Path:
    """The most recent recruitment export in `directory`.

    Newest is decided by **the date in the filename**, not the file's mtime.
    That is the same trap this whole feature exists to avoid: copying a file
    resets its mtime, so on a machine the exports were copied to, every one of
    them looks like it arrived on the day of the copy. The name carries the real
    date. An export whose name has no readable date sorts last rather than being
    ignored, so it is still usable when it is all there is.

    Raises FileNotFoundError naming the directory and the pattern — a missing
    export must be diagnosable, never indistinguishable from "nobody applied".
    """
    folder = Path(directory) if directory else DEFAULT_LIST_DIR

    def sort_key(path: Path):
        match = EXPORT_DATE.search(path.name)
        return (1, path.name) if match else (0, path.name)

    exports = sorted(folder.glob(EXPORT_GLOB), key=sort_key, reverse=True)
    if exports:
        return exports[0]

    fallback = folder / FALLBACK_NAME
    if fallback.exists():
        return fallback

    raise FileNotFoundError(
        f"No recruitment export in '{folder}'. Expected a file named like "
        f"'Recruitment_Export_2026-08-06.csv' (or '{FALLBACK_NAME}'), or pass "
        f"--recruitment-list with an explicit path."
    )

# The OData export uses ISO 8601 in UTC; the friendly export uses UK dates.
# '01/04/2026' is 1 April, never 4 January — parsing it the American way would
# shift a submission by nine months, which on its own is enough to clear a
# six-month embargo. The formats are therefore pinned explicitly rather than
# left to a guessing parser, and the day-first ones are tried first so an
# ambiguous value can never be read month-first by accident.
_DATE_FORMATS = (
    "%Y-%m-%dT%H:%M:%SZ",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d",
    "%d/%m/%Y %H:%M:%S",
    "%d/%m/%Y %H:%M",
    "%d/%m/%Y",
)

# SharePoint escapes characters it cannot use in an internal name as _xHHHH_,
# with astral characters running to eight hex digits (_x0001f4e7_ is 📧).
_SP_ESCAPE = re.compile(r"_x([0-9a-fA-F]{4,8})_")


class Application(NamedTuple):
    """One row of the List: a single application by one candidate."""

    staff_number: str
    submitted_at: dt.date
    role: str
    # Reported verbatim, never interpreted. INTERVIEW DECISION is not the
    # YES/NO it looks like — the live export also carries PENDING and HOLD —
    # so nothing here may treat a non-YES as a NO.
    interview_decision: str  # YES / NO / PENDING / HOLD / ''
    final_approval: str  # APPROVED / REJECTED / PENDING / HOLD / ''
    financial_year: str = ""  # declared campaign, normalised: '2026' -> 'FY26'
    # The IDP (simulator) stage's own decision/approval pair, reported
    # verbatim like the two above. Appended after financial_year, not
    # inserted earlier, so every existing positional Application(...) call
    # site stays valid.
    idp_sim_decision: str = ""  # YES / NO / PENDING / HOLD / ''
    final_idp_approval: str = ""  # APPROVED / REJECTED / PENDING / ''
    # The List's own per-application id — distinct even for two applications
    # by the same person for the same role. Appended last for the same
    # reason as the pair above: every existing positional call site stays
    # valid.
    job_number: str = ""
    # When the candidate was actually interviewed (ACTUALINTERVIEWDATE), or
    # None if they never were — typically an application form rejected before
    # interview. The planned INTERVIEWDATE is deliberately not used: a
    # scheduled interview that never happened is no interview. The embargo is
    # measured from this date when present; see `closed_on`.
    interview_date: Optional[dt.date] = None
    # The earlier-stage INTERVIEW column: was the candidate taken to
    # interview at all? NO is an application-stage rejection — the form was
    # turned down, so there is no interview and no post-interview DECISION.
    invited_to_interview: str = ""  # YES / NO / PENDING / ''


def _decode_sharepoint(name: str) -> str:
    """Turns 'Staff_x0020_Number' back into 'Staff Number'."""
    def replace(match):
        try:
            return chr(int(match.group(1), 16))
        except (ValueError, OverflowError):
            return " "
    return _SP_ESCAPE.sub(replace, name or "")


def _normalise_header(header: str) -> str:
    """Reduces an exported column label to a stable lookup key.

    Decodes SharePoint's escapes, then strips decorative emoji and any other
    non-alphanumeric noise, collapses whitespace and lowercases — so
    '🟣 APPLICATION SUCCESSFUL 🟣', 'APPLICATIONSUCCESSFUL' and
    'Application Successful' all resolve to the same key.
    """
    cleaned = re.sub(r"[^0-9a-zA-Z]+", " ", _decode_sharepoint(header))
    return " ".join(cleaned.split()).lower()


def unwrap(value: str) -> str:
    """Extracts the useful text from a SharePoint choice field.

    The OData export renders a choice as
    '{"@odata.type":"...","Id":2,"Value":"LTC"}'. Anything that is not such an
    envelope is returned unchanged, so the friendly export passes straight
    through.
    """
    value = (value or "").strip()
    if not value.startswith("{"):
        return value
    try:
        decoded = json.loads(value)
    except (ValueError, TypeError):
        return value
    if isinstance(decoded, dict) and "Value" in decoded:
        return str(decoded["Value"] or "").strip()
    return value


# Lookup keys: the normalised header with spaces removed, which is what makes
# 'APPLICATION SUCCESSFUL' and 'APPLICATIONSUCCESSFUL' the same column.
_CREATED = "created"
_STAFF_NUMBER = "staffnumber"
_ROLE = "positionappliedfor"
_FINANCIAL_YEAR = "financialyear"
_FINAL_APPROVAL = "finalapproval"
_IDP_SIM_DECISION = "idpsimdecision"
# The real OData header truncates 'applied for' to 'applied_x' at
# SharePoint's 32-character internal-name limit — a prefix match on this
# still finds it, and also matches the friendly export's plain
# 'JOB NUMBER APPLIED FOR'.
_JOB_NUMBER = "jobnumberapplied"
# Exact match: the OData export also carries INTERVIEWDATE (the planned date),
# which normalises to a different key and is intentionally not read.
_ACTUAL_INTERVIEW_DATE = "actualinterviewdate"
# Exact match only (see load_report): a prefix search for "interview" would
# land on INTERVIEWDATE and its siblings.
_INVITED_TO_INTERVIEW = "interview"

# The friendly export labels this "🔴 INTERVIEW DECISION 🔴"; the OData one
# calls it plain DECISION. Exact matching resolves DECISION ahead of its
# DECISION#Id companion, and IDPSIMDECISION shares no prefix with either.
_INTERVIEW_DECISION = ("interviewdecision", "decision")

# Unlike the columns above, this one's OData internal name is not a plain
# prefix match: the List column was itself created with a 🔴 in its display
# name, so SharePoint's auto-generated internal name carries the escaped
# emoji and a truncated tail — 'OData__x0001f534_FINALIDPAPPROVAL_x000' —
# which normalises to 'odatafinalidpapprovalx000'. locate()'s prefix search
# cannot find "finalidpapproval" inside that; see locate_containing() below.
_FINAL_IDP_APPROVAL = "finalidpapproval"

# Readable names for the error message, since the lookup keys are squashed.
_COLUMN_LABELS = {_CREATED: "Created", _STAFF_NUMBER: "Staff Number"}

REQUIRED_COLUMNS = (_CREATED, _STAFF_NUMBER)


def parse_financial_year(value: str) -> str:
    """Normalises the List's declared financial year to 'FY26'.

    The export stores it as a quoted string — the raw cell is literally
    `'2026'`, apostrophes included — so the value is unquoted rather than merely
    trimmed. Accepts '2026', "'2026'", 'FY26' and 'FY2026'.

    Returns '' when the column is absent or unreadable, which sends the caller
    to the submission date instead. Guessing here would be worse than
    admitting ignorance: the campaign decides what is graded and what an
    embargo is measured against.
    """
    digits = re.sub(r"\D", "", value or "")
    if len(digits) not in (2, 4):
        return ""
    return f"FY{digits[-2:]}"


def campaign_of_application(application: "Application") -> str:
    """The campaign an application belongs to.

    Prefers the year the List declares over the one its date implies. A campaign
    can open before 1 October — FY27 applications arrive during September while
    FY26 is still live — so deriving the campaign from the submission date
    misfiles every early arrival. This is the same reason `config/campaign.txt`
    is declared rather than detected; the export now lets the same principle
    apply per application.

    Falls back to the date for exports predating the column.
    """
    return application.financial_year or fy_for_date(application.submitted_at)


def parse_date(value: str) -> Optional[dt.date]:
    """Parses a List timestamp to a date, or None if it is absent/unreadable.

    Returns a date rather than a datetime: the embargo is measured in months,
    so the time of day is noise, and dropping it keeps comparisons obvious.
    """
    value = (value or "").strip()
    if not value:
        return None
    for fmt in _DATE_FORMATS:
        try:
            return dt.datetime.strptime(value, fmt).date()
        except ValueError:
            continue
    return None


def load_applications(path: Optional[Path] = None) -> List[Application]:
    """Reads every application from the List export, oldest first.

    Rows with no staff number or no readable submission date are skipped: both
    are required to place an application in time and attribute it to a person,
    and a row missing either cannot participate in an embargo decision. The
    count of skipped rows is available via `load_report()` for callers that
    need to surface it.

    Raises FileNotFoundError if the export is absent, and ValueError if it is
    present but missing a required column — a silently empty result would read
    as "nobody has applied before", which is the one wrong answer that clears
    every candidate.
    """
    applications, _ = load_report(path)
    return applications


def load_report(path: Optional[Path] = None):
    """`load_applications`, plus a count of rows that could not be used.

    Returns (applications, skipped). Separated so the normal call site stays
    tidy while the pipeline can still report how much of the export it ignored.
    """
    list_file = Path(path) if path else find_export()

    # utf-8-sig: the export carries a BOM, and leaving it attached would turn
    # the first header into '﻿Created' and break the lookup.
    with open(list_file, newline="", encoding="utf-8-sig") as handle:
        reader = csv.reader(handle)
        try:
            headers = next(reader)
        except StopIteration:
            raise ValueError(f"'{list_file}' is empty — no header row.")

        # Keys are the normalised header with spaces removed, so the friendly
        # export's 'APPLICATION SUCCESSFUL' and the OData export's
        # 'APPLICATIONSUCCESSFUL' land on the same key. First occurrence wins:
        # 'Position applied for' must beat its trailing 'Position applied
        # for#Id' companion, which normalises to a longer, distinct key anyway.
        index: Dict[str, int] = {}
        for position, header in enumerate(headers):
            index.setdefault(_normalise_header(header).replace(" ", ""), position)

        def _best_match(candidates: List[str]) -> Optional[int]:
            # The OData export pairs each choice column with companions
            # ('...#Id', '...#Claims'), which share its prefix (or contain
            # the key, for locate_containing) and would otherwise make every
            # match ambiguous. Drop them first.
            real = [h for h in candidates if not h.endswith(("id", "claims", "odatatype"))]
            candidates = real or candidates
            if not candidates:
                return None
            # Shortest wins: the plain column is always a prefix of its
            # decorated siblings. Still refuse a genuine tie between two
            # different columns of equal length.
            candidates.sort(key=len)
            if len(candidates) > 1 and len(candidates[0]) == len(candidates[1]):
                return None
            return index[candidates[0]]

        def locate(key: str) -> Optional[int]:
            """Column position for a key: exact match, else a unique prefix.

            SharePoint truncates internal names to 32 characters, sometimes
            mid-escape ('Have_x0020_you_x0020_applied_x00'), so an exact match
            is not always possible. A prefix is accepted only when exactly one
            header starts with it — an ambiguous prefix (`created` against both
            'Created' and 'Created By') must never silently pick one.
            """
            if key in index:
                return index[key]
            return _best_match([h for h in index if h.startswith(key)])

        def locate_containing(key: str) -> Optional[int]:
            """Column position for a key appearing anywhere in the header.

            Only needed for a List column whose *display* name itself was
            created with an emoji in it — SharePoint's auto-generated
            internal name then wraps ours ('OData__x0001f534_FINALIDPAPPROVAL_x000')
            instead of starting with it, so locate()'s prefix search can't
            find it. Same disambiguation as locate(): companions are dropped
            first, and a genuine tie refuses to guess.
            """
            return _best_match([h for h in index if key in h])

        positions = {key: locate(key) for key in
                     (_CREATED, _STAFF_NUMBER, _ROLE, _FINANCIAL_YEAR,
                      _FINAL_APPROVAL, _IDP_SIM_DECISION, _JOB_NUMBER,
                      _ACTUAL_INTERVIEW_DATE)}
        positions[_FINAL_IDP_APPROVAL] = (
            locate(_FINAL_IDP_APPROVAL) or locate_containing(_FINAL_IDP_APPROVAL)
        )
        missing = [c for c in REQUIRED_COLUMNS if positions.get(c) is None]
        if missing:
            raise ValueError(
                f"'{list_file}' is missing required column(s): "
                f"{', '.join(_COLUMN_LABELS.get(c, c) for c in missing)}. "
                f"Found: {', '.join(headers[:20])}"
            )
        interview_position = next(
            (p for p in (locate(c) for c in _INTERVIEW_DECISION)
             if p is not None), None
        )
        invited_position = index.get(_INVITED_TO_INTERVIEW)

        def field(row: List[str], position: Optional[int]) -> str:
            if position is None or position >= len(row):
                return ""
            return unwrap(row[position])

        applications: List[Application] = []
        skipped = 0
        for row in reader:
            if not any((cell or "").strip() for cell in row):
                continue  # trailing blank line
            staff_number = field(row, positions[_STAFF_NUMBER])
            submitted_at = parse_date(field(row, positions[_CREATED]))
            if not staff_number or submitted_at is None:
                skipped += 1
                continue
            applications.append(
                Application(
                    staff_number=staff_number,
                    submitted_at=submitted_at,
                    role=field(row, positions[_ROLE]),
                    interview_decision=field(row, interview_position).upper(),
                    final_approval=field(row, positions[_FINAL_APPROVAL]).upper(),
                    financial_year=parse_financial_year(
                        field(row, positions[_FINANCIAL_YEAR])
                    ),
                    idp_sim_decision=field(row, positions[_IDP_SIM_DECISION]).upper(),
                    final_idp_approval=field(row, positions[_FINAL_IDP_APPROVAL]).upper(),
                    job_number=field(row, positions[_JOB_NUMBER]),
                    interview_date=parse_date(
                        field(row, positions[_ACTUAL_INTERVIEW_DATE])
                    ),
                    invited_to_interview=field(row, invited_position).upper(),
                )
            )

    # Oldest first, so "the most recent prior application" is simply the last
    # match when scanning, and ordering is deterministic for tests.
    applications.sort(key=lambda a: (a.submitted_at, a.staff_number))
    return applications, skipped


def submitted_dates(applications: List[Application]) -> Dict[tuple, dt.date]:
    """Maps (staff number, campaign, role) -> the date that application arrived.

    The campaign comes from the submission date itself via `fy_for_date`, so the
    export needs no campaign column of its own.

    **Where a candidate applied more than once for the same role in the same
    campaign, the latest date wins.** This is real, not hypothetical: 860775 has
    two FY26 LTC rows, 4 June and 15 July, but only one graded essay. The essay
    on file is the most recent submission, so the most recent date is the one
    that describes it.
    """
    dates: Dict[tuple, dt.date] = {}
    for application in applications:
        key = (
            application.staff_number,
            campaign_of_application(application),
            application.role,
        )
        existing = dates.get(key)
        if existing is None or application.submitted_at > existing:
            dates[key] = application.submitted_at
    return dates


def submitted_for(
    dates: Dict[tuple, dt.date], staff_number: str, campaign: str, role: str
) -> Optional[dt.date]:
    """The submission date for one graded entry, or None if it is not known.

    Falls back to ignoring the role, which covers a candidate whose List entry
    records the post differently from the filename that was graded. Returns None
    rather than any nearby date when nothing matches — a Submitted cell must
    never be an inference.
    """
    exact = dates.get((staff_number, campaign, role))
    if exact is not None:
        return exact
    same_campaign = [
        date for (staff, camp, _), date in dates.items()
        if staff == staff_number and camp == campaign
    ]
    return max(same_campaign) if same_campaign else None


def application_history(
    applications: List[Application], staff_numbers
) -> List[Dict]:
    """Every application by a candidate in this report who has applied before.

    Built from the List rather than from the grading cache, which is what makes
    it survive a cache rebuild: the cache remembers only what this pipeline
    graded, while the List records every application there has ever been —
    including ones predating this pipeline, and ones never graded here at all.

    Restricted to `staff_numbers` — the candidates in the current report — so it
    answers "for the people I am assessing now, what is their history?" That
    pairs with the Embargo column, which likewise only speaks about candidates
    in the current campaign.

    Candidates confined to a single financial year are left out: their one row
    is already the Summary, and including all of them would bury the few
    returning candidates the sheet exists to show.
    """
    wanted = {str(n) for n in (staff_numbers or ())}
    grouped = by_staff_number(
        [a for a in applications if a.staff_number in wanted]
    )

    rows: List[Dict] = []
    for staff_number, history in grouped.items():
        campaigns = {campaign_of_application(a) for a in history}
        if len(campaigns) < 2:
            continue
        for application in history:
            rows.append({
                "candidate_number": staff_number,
                "campaign": campaign_of_application(application),
                "role": application.role,
                "submitted": application.submitted_at,
                "interview_decision": application.interview_decision,
                "final_approval": application.final_approval,
            })

    rows.sort(key=lambda r: (r["candidate_number"], r["campaign"], r["submitted"]))
    return rows


def was_rejected(application: Application) -> bool:
    """True when this application was rejected at any stage: not taken to
    interview (INTERVIEW = NO), or a rejection on any of its four decision
    fields.

    The decision fields (invited_to_interview, interview_decision,
    idp_sim_decision) use YES/NO/PENDING/HOLD; the two approval fields
    (final_approval, final_idp_approval) use APPROVED/REJECTED/PENDING —
    different enumerations for the same underlying "no" answer.
    """
    return (
        application.invited_to_interview == "NO"
        or application.interview_decision == "NO"
        or application.idp_sim_decision == "NO"
        or application.final_approval == "REJECTED"
        or application.final_idp_approval == "REJECTED"
    )


def is_open(application: Application) -> bool:
    """True while an application has no outcome yet: not rejected on any
    field, not approved on either approval field, and not put on HOLD at
    final approval. An open application can still lead to an interview,
    which is what Double Application guards.

    Final approval HOLD closes an application without rejecting it, so it
    never triggers an embargo either (see `was_rejected`).
    """
    return (
        not was_rejected(application)
        and application.final_approval not in ("APPROVED", "HOLD")
        and application.final_idp_approval != "APPROVED"
    )


def campaigns_adjacent(a: Application, b: Application) -> bool:
    """True when two applications fall in the same or neighbouring financial
    years — close enough to be live at once, including either side of the
    1 October turnover. An unreadable campaign label never matches."""
    try:
        years = [int(campaign_of_application(x)[2:]) for x in (a, b)]
    except ValueError:
        return False
    return abs(years[0] - years[1]) <= 1


def closed_on(application: Application) -> Optional[Tuple[dt.date, str]]:
    """When a closed application closed, and which date that is — or None
    while it is still open (`is_open`).

    The interview date when the candidate was interviewed ("interview");
    otherwise — typically a form rejected before interview — the submission
    date ("application"), since the List records no decision date. That
    stand-in is only trusted across seasons; see `overlapped` for how an
    undated decision is placed within one.

    An interview dated before its own application is a data-entry error (the
    live List has one in 2023 against a 2026 application) and is ignored in
    favour of the submission date: trusting it would close the embargo window
    early and clear the candidate.
    """
    if is_open(application):
        return None
    if (application.interview_date is not None
            and application.interview_date >= application.submitted_at):
        return application.interview_date, "interview"
    return application.submitted_at, "application"


def overlapped(a: Application, b: Application) -> bool:
    """True when two applications were live at the same time: in the same or
    a neighbouring financial year, and each submitted on or before the other
    closed (or while the other is still open).

    An application closed with no date on record (not taken to interview,
    say) is assumed to have closed after every other application that
    season was made — the decisions come after the round's applications are
    in — so within one season it always overlaps. Across seasons its
    `Created` date stands in for the decision.
    """
    if not campaigns_adjacent(a, b):
        return False
    for first, second in ((a, b), (b, a)):
        closed = closed_on(first)
        if closed is None or second.submitted_at <= closed[0]:
            continue
        undated = closed[1] == "application"
        if undated and campaign_of_application(first) == campaign_of_application(second):
            continue
        return False
    return True


def double_applications(
    applications: List[Application], campaign: str
) -> Dict[tuple, List[Application]]:
    """Maps (staff number, job number) -> the candidate's other applications
    that make it a double application, for each application in `campaign`
    that has any.

    Within one season, any other application counts, whatever its timing or
    outcome: applying for more than one job in a recruitment season is what
    the column reports. Across the 1 October boundary, only an application
    live at the same time counts (`overlapped`) — that catches the rare
    candidate who applies either side of it, while a rejection followed by a
    next-season application stays an embargo only. The flag is history: it
    stays once either half is rejected, approved or put on hold.
    """
    found: Dict[tuple, List[Application]] = {}
    for staff_number, history in by_staff_number(applications).items():
        for current in history:
            if campaign_of_application(current) != campaign:
                continue
            others = [
                other for other in history
                if other is not current and (
                    campaign_of_application(other) == campaign
                    or overlapped(current, other)
                )
            ]
            if others:
                found.setdefault((staff_number, current.job_number), []).extend(others)
    return found


def by_staff_number(applications: List[Application]) -> Dict[str, List[Application]]:
    """Groups applications by candidate, preserving the oldest-first order."""
    grouped: Dict[str, List[Application]] = {}
    for application in applications:
        grouped.setdefault(application.staff_number, []).append(application)
    return grouped


def rows_for(
    applications: List[Application], staff_number: str, campaign: str
) -> List[Application]:
    """This candidate's List rows within one campaign.

    Used to back-fill the Job Number column for an essay whose filename
    doesn't carry one (see main._apply_job_numbers): a written assignment
    on disk names only the candidate and role, so telling two applications
    for the same role apart — when there even are two — has to come from
    here.
    """
    return [
        a for a in applications
        if a.staff_number == staff_number and campaign_of_application(a) == campaign
    ]
