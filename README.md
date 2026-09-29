# essaygrader2

Pipeline for grading instructor-candidate essays with Claude. Reads PDF essays
from a folder, sends each one to Claude for evaluation against a defined
rubric, and produces a structured Excel report with classification,
strengths, weaknesses, and per-question feedback.

This is the **active version** of the project. For the older CSV-based
version with anonymisation, see `../essaygrader/`.

---

## What it does

1. Reads every PDF in `input/essays/`, expecting filenames in the format
   `{candidate_number}_{role}_assignment.pdf`
2. Extracts essay text from each PDF
3. Sends each essay to Claude (Sonnet 5) along with the grading rubric —
   essays already graded in a previous run (and unchanged) are served from a
   local cache instead of being regraded (see *Incremental runs* below)
4. Screens every pair of essays for plagiarism (see below) — candidates in a
   high-risk pair are automatically downgraded to **Maybe**
5. Checks the re-application embargo against the recruitment export (see
   *The recruitment export* below)
6. Writes a four-sheet Excel report to
   `output/ai_essay_grading_report_<campaign>.xlsx` — one file per campaign,
   so running FY26 never overwrites FY27's report
   - **Summary**: one row per candidate — `Financial Year`, `Submitted` (the
     real submission date), `Double Application` and its detail, `Embargo`
     (YES/NO/UNKNOWN) and `Embargo Detail`, classification colour-coded, the cross-cutting
     scores, `File Format`, `Rubric Version`, and a colour-coded
     `Plagiarism Flag` column (empty when clean)
   - **Detailed**: strengths, weaknesses, rationale, AI risk indicators, and a
     summary column per question (Q1/Q2/Q3), keyed by canonical question number
     so a candidate who answered out of sequence still lines up with the rest
   - **Similarity**: one row per flagged essay pair with similarity scores,
     Claude's verdict and quoted shared evidence
   - **History**: every application by a candidate **in this report** who has
     applied in more than one financial year — role, submission date, interview
     decision and final approval, for each year. Built from the recruitment
     list rather than the grading cache, so it survives a cache rebuild and can
     show applications that were never graded here at all

**Every sheet carries `Financial Year`** — as the number `2026`, matching the
recruitment List's own `FINANCIALYEAR` field. Once the List holds more than one
campaign, a staff number alone is no longer unique, so downstream automation
joins on **staff number + financial year**; the column is spelled and typed the
same on both sides so that join needs no translation.

The report includes three empty columns (`Human Override`, `Override Reason`,
`Reviewed`) for the reviewer to fill in. These are wired in early to support
the planned RAG/feedback phase in essaygrader3 — they are intentionally blank
on first generation.

---

## Project structure

```
essaygrader2/
├── input/                         # gitignored: holds personal data
│   ├── essays/                    # drop PDFs here
│   │   ├── 12345_LTC_assignment.pdf
│   │   └── ...
│   └── Recruitment_Export_2026-08-15.csv   # nightly List export
│
├── output/
│   ├── ai_essay_grading_report_FY26.xlsx    # one per campaign
│   ├── ai_essay_grading_report_FY27.xlsx
│   └── grading_cache.json         # incremental cache (auto-managed)
│
├── config/
│   ├── campaign.txt               # the current campaign, e.g. FY26
│   ├── essay_prompt.txt           # the grading rubric sent to Claude
│   └── plagiarism_prompt.txt      # the pair-review prompt for plagiarism verdicts
│
├── src/
│   ├── campaign.py                # which financial year a run belongs to
│   ├── pdf_loader.py              # filename parsing + PDF text extraction
│   ├── essay_grader.py            # Claude API calls, retry logic, JSON parsing
│   ├── grading_cache.py           # incremental cache: only grade new/changed essays
│   ├── plagiarism_checker.py      # pairwise similarity screen + Claude verdicts
│   ├── text_extractors.py         # PDF / Word / Pages text, with OCR fallback
│   ├── ocr.py                     # OCR for scanned or broken-font submissions
│   ├── recruitment_list.py        # reads the List export: dates, FY, decisions
│   ├── embargo.py                 # the six-month re-application rule
│   ├── report_writer.py           # Excel report generation
│   ├── progress.py                # the progress bar for the long Claude loops
│   └── main.py                    # five-step orchestrator
│
├── tests/                         # unit tests, no API calls
│   ├── test_campaign.py
│   ├── test_embargo.py
│   ├── test_grading_cache.py
│   └── ...
│
├── web/                           # FastAPI wrapper for hosting this as a web app
│   ├── app.py                     # routes, auth gate, static index page
│   ├── jobs.py                    # runs `python src/main.py` as a background job
│   ├── uploads.py                 # essays-folder / recruitment-CSV upload handling
│   └── static/index.html          # the single-page UI (no build step)
│
├── deploy/                        # launchd + Tailscale Funnel hosting (see deploy/README.md)
│
├── .env                           # ANTHROPIC_API_KEY (gitignored)
├── .env.example                   # template for .env
├── requirements.txt
└── README.md                      # this file
```

---

## Prerequisites

- Python 3.13 (any 3.10+ should work, 3.13 is what the project was developed on)
- An Anthropic API key with billing configured
  (https://console.anthropic.com/settings/billing — pay-as-you-go from the
  first request, no free tier)
- A network path that doesn't intercept TLS to `api.anthropic.com` — see the
  Troubleshooting section below

---

## Setup

```powershell
# Clone or pull the project, then from the project root:

# 1. Create and activate a virtual environment
python -m venv venv
.\venv\Scripts\Activate.ps1

# 2. Install dependencies
pip install -r requirements.txt

# 3. Create your .env from the template, then edit it to add your API key
copy .env.example .env
notepad .env

# 4. (Optional) verify the API key works in isolation
python -c "from dotenv import load_dotenv; import os; load_dotenv(); print('Key loaded:', bool(os.getenv('ANTHROPIC_API_KEY')))"
```

---

## Running

```powershell
# 1. Drop your candidate PDFs into input/essays/
#    Filenames must match: {candidate_number}_{role}_assignment.pdf
#    Example: 12345_LTC_assignment.pdf
#    Valid roles: LTC, TFO, TRI, TFO TRI

# 2. Drop the nightly recruitment export into input/
#    Example: Recruitment_Export_2026-08-15.csv

# 3. Check config/campaign.txt names the current campaign (e.g. FY26)

# 4. See what a run would cost before spending anything
python src\main.py --dry-run

# 5. Run the pipeline
python src\main.py

# 6. Open output/ai_essay_grading_report_FY26.xlsx
```

A clean run for ~5 essays takes 30 seconds to a couple of minutes,
depending on essay length and network latency.

### Nothing is graded until you say so

Before spending anything, a run shows what it is about to grade **and why**, and
waits:

```
❓ About to grade 157 essay(s):
         3  new submission
       154  older rubric

   [y] grade all 157
   [o] only the 3 new/changed — skip the rubric regrade
   [n] cancel
```

The reasons matter more than the total. Editing the rubric marks **every**
cached grade stale, so an ordinary run can quietly turn into a full regrade —
`154 older rubric` is what tells you that is about to happen, and `[o]` is how
you take just the new work instead. That is the incremental case: adding a
handful of new submissions to an already-graded corpus costs only those few.

`[o]` appears only when there is a mix; if everything is new there is nothing to
narrow to. Cancelling stops the run without writing a report. A non-interactive
run (no terminal) proceeds without asking, as does `--yes`.

### While it runs

A full regrade of 154 essays takes hours, so grading shows a progress bar with
an estimate. Finished essays scroll past above it, one line each, and the bar
names the candidate currently with Claude — so a slow call looks different from
a hung one:

```
📤 Sending essays to Claude...
  ✓ 860775 TRI   Priority Interview                     18s
  ✓ 850237 TRI   Maybe                                  24s
     ! ConnectionError (attempt 1/4); retrying in 2s...
  ✓ 870509 LTC   Do Not Interview                       41s
  [███████████░░░░░░░░░░░░░░░░░░░]  47/154 ·  31% · 14m elapsed · ~30m left · 861204 TFO
```

The estimate is the mean essay so far, and is hidden until three have finished —
a projection off one essay is a guess wearing a number's clothes. The plagiarism
screen gets the same bar over its Claude verdicts.

**Redirecting to a file turns the bar off.** `python src\main.py > run.log`
writes one plain line per essay with no control characters, so the log stays
readable. The same is true anywhere the output is not a terminal.

---

## Command-line flags

| Flag | What it does |
|---|---|
| `--dry-run` | Reports what would be graded, and why, then exits **without calling the API**. Run it before any rubric, model or extractor change — those invalidate cached grades, and this is how you see the bill first. |
| `--report-only` | Rebuilds the Excel report from cached grades without grading anything. Use it to pick up a *reporting* change. Still runs the plagiarism screen, which the Similarity sheet needs, so it costs a couple of calls rather than nothing. |
| `--roles TRI` or `--roles TRI,TFO` | Scopes a rubric-driven **regrade** to particular roles. New and edited submissions are always graded whatever their role — scoping never suppresses new work, or the report would silently gain a hole. |
| `--fy FY26` | Reports on a specific campaign, overriding `config/campaign.txt` for one run. Earlier campaigns stay cached, so a past year's report can be regenerated at any time. |
| `-y`, `--yes` | Grade without asking for confirmation. For scripts; interactively you want the prompt. |
| `--grade-scope {all,new}` | Answers the run confirmation non-interactively without needing `-y`: `all` grades everything due, `new` grades only the new/changed essays (same choice as `[o]` above). Mainly used by the web UI — see below. |
| `--recruitment-list PATH` | Uses a specific export instead of the newest one found in `input/`. |

---

## Hosting as a web app

`web/` wraps this same pipeline in a small FastAPI app — upload the essays folder and the
recruitment CSV from a browser, preview what a run would grade (the same `[y]`/`[o]`/`[n]`
choice above, as buttons), watch it run, and download the finished report. It shells out to
`python src/main.py --grade-scope ...` for the actual run, so behavior can never drift from
the command line above. See `deploy/README.md` for running it locally (`venv/bin/uvicorn
web.app:app --port 8002`) or hosting it permanently via launchd + Tailscale Funnel.

The browser's progress bar is fed by reading that subprocess's stdout. A pipe is never a
terminal, so the pipeline prints the plain per-essay lines described under *While it runs*
rather than drawing a bar, and `web/jobs.py` parses them with **`progress.parse_progress` —
the parser that lives next to the code that prints the line**. That is deliberate: when the
web layer kept its own private regex, changing the per-essay line silently froze the
browser's bar at 0% for a whole run without raising a single error. If you change what
`Bar.advance()` prints, change `PROGRESS_RE` with it; `tests/test_jobs.py` drives the real
grading loop and parses its real output, so it will tell you if you forget.

---

## Campaigns (financial years)

Recruitment runs in financial years, **1 October to 30 September**, each named
for the year it ends in: 1 Oct 2025 – 30 Sep 2026 is `FY26`. Every campaign
starts from scratch — the report contains only that campaign's candidates, and
plagiarism screening compares only within it.

The campaign lives in **`config/campaign.txt`**, one line, changed once when the
campaign turns over.

**It is declared, not detected**, for two reasons that both bite in practice:
submission files carry no usable date (copying PDFs resets their mtime), and the
calendar is not authoritative either, since FY27 applications arrive during
September while FY26 is still live. A date-derived rule would misfile them
silently. The date is used only for a default and for a warning when the setting
looks stale; it never overrides the file.

Nothing is ever deleted. Earlier campaigns stay in the grading cache and can be
reported on with `--fy FY26` at any time. A candidate who applied in FY26 and
re-applies in FY27 gets a **separate** cache entry, so last year's grade
survives, and `--fy FY26` can rebuild last year's report.

The **History** sheet does not depend on the cache at all: it is built from the
recruitment list, which records every application there has ever been. So even
if the cache were deleted and rebuilt from scratch, a returning candidate's
prior applications — with their dates and outcomes — still appear. Only the
*grades* live in the cache, and those are also in each campaign's own report
file.

### A run will not grade another campaign's essays

`input/essays/` is not campaign-aware — every PDF in it is loaded, whatever
campaign is being run. Without a check, running `--fy FY26` while last year's
folder still held the FY27 submissions would treat all ~150 of them as **new
FY26 candidates**: graded at full price, filed under the wrong campaign, and
appearing thereafter in History as returning applicants.

The export knows better, so each essay is checked against it **before anything is
graded**:

- the candidate has an application in the campaign being run → graded
- the candidate is in the export but only in *other* campaigns → **left out**,
  named individually, with the campaign they actually belong to
- the candidate is absent from the export → graded; absence is not evidence
- there is no export at all → everything is graded, as before

`--dry-run` reports the exclusions too, so the mistake surfaces while it is still
free. Running `--dry-run --fy FY27` against an FY26 folder reports **0 API
calls** rather than 154.

---

## The recruitment export

The second input, alongside the written assignments: a CSV export of the
Instructor Recruitment Master List (a Microsoft List), backed up nightly.

- Put it in **`input/`**, named `Recruitment_Export_<date>.csv`. The newest is
  chosen by **the date in the filename**, not the file's modification time —
  copying a file resets its mtime, so the name is the only reliable signal.
- `input/` is gitignored, which matters: the export contains names and email
  addresses and must not be committed.
- It is opened **read-only**. Every output of this pipeline goes to the Excel
  workbook; the master list is never written to.

Four columns are read from it.

**`Created`** — the submission date. It cannot be recovered from the PDFs:
filesystem mtimes are reset by copying, and a PDF's internal `CreationDate`
records when the document was *authored*, so a candidate reusing an old file
would look like an older applicant than they are.

**`FINANCIALYEAR`** — the campaign the application belongs to, declared as a
year (`2026` means FY26). This is **preferred over deriving the campaign from
the submission date**, because a campaign can open before 1 October: an FY27
application arriving in September is genuinely FY27, and a date-derived rule
would file it as FY26. That is the same reason `config/campaign.txt` is declared
rather than detected — the export simply lets the principle apply per
application as well as per run.

Exports predating the column fall back to the submission date, so older backups
still load.

**`INTERVIEW DECISION`** and **`FINAL APPROVAL`** — what happened to each
application, shown on the History sheet so a returning candidate's previous
outcome sits beside their current one. Both are reported **verbatim and never
interpreted**: `INTERVIEW DECISION` is not the YES/NO it looks like, and the
live export also carries `PENDING` and `HOLD`, so nothing here treats a non-YES
as a NO. If your own automation reads that column, handle four values.

Everything else in the export is ignored.

Both export shapes are handled: the friendly export (display headers with emoji,
UK `dd/mm/yyyy` dates) and SharePoint's raw OData export (escaped internal names
like `Staff_x0020_Number`, ISO 8601 dates, values wrapped in JSON).

### The re-application embargo

Unsuccessful candidates may not re-apply within **six months** of a
rejection. The Summary's `Embargo` column flags an application in two cases:

- **Re-application.** It was submitted within six months *after* another of
  the candidate's applications was rejected. The six months run from the
  rejected application's actual interview date (`ACTUALINTERVIEWDATE`). If
  there was no interview, they run from its `Created` date. The planned
  `INTERVIEWDATE` is not used.
- **Double application.** Another of the candidate's applications that was
  live at the same time (see *Double Application* below) was rejected. A
  rejection on one half of a double application counts against the other,
  whichever was submitted or decided first.

- **Any role counts:** the embargo attaches to the person, not the post.
- **Only a rejection counts,** at any stage: `INTERVIEW` = `NO` (not taken to
  interview), `INTERVIEW DECISION` or `IDP SIM DECISION` = `NO`, or
  `FINAL APPROVAL` or `FINAL IDP APPROVAL` = `REJECTED`. Any one is enough.
- **Undated rejections.** The List records no date for a "not taken to
  interview" decision. Within a season, it is assumed to come after the
  season's other applications were made, so they count as a double
  application. Across seasons, `Created` stands in for it.
- **Per job:** the flag goes on the application submitted after the rejection
  (matched by Job Number), not on the rejected job's own row. A row whose Job
  Number match failed falls back to the staff number, so a failed match never
  hides an embargo.
- **Reported, never enforced.** An embargoed candidate is still graded and still
  appears in the report. A human decides.

It is reported in **two columns**: `Embargo` is a plain verdict for automation
to filter on, and `Embargo Detail` carries the reasoning for a human.

| `Embargo` | `Embargo Detail` |
|---|---|
| `YES` | `⚠ Re-applied 1d (0.0 months) after FY26 interview on 24 Jul 2026 (LTC) — interview: NO, approval: REJECTED` |
| `YES` | `⚠ Double application — TRI job 17092 (FY26) rejected at interview on 01 Sep 2026 — interview: NO, approval: REJECTED` |
| `NO` | *(blank)* |
| `UNKNOWN` | `not in recruitment list` |
| `UNKNOWN` | `recruitment list missing — embargo not checked` |

No cell ever has to be read as "checked and clear" by being empty — `NO` says so
outright, and `UNKNOWN` says the opposite just as plainly.

### Double Application

The aim is to make sure no one is interviewed twice. `Double Application` is
`YES` when the candidate has another application:

- in the **same financial year**, whatever its timing or outcome; or
- in a **neighbouring** financial year, if it was **live at the same time**:
  each submitted before the other closed. This catches someone who applies
  either side of 1 October, while a rejection followed by a next-season
  application stays an Embargo only.

An application closes when it is rejected,
approved or put on hold (Final Approval = HOLD), on its interview date, or on
its `Created` date if it has none (except within a season; see *Undated
rejections* above). Because it reads the recruitment List, it catches an
application made just the other side of 1 October, which is not a row of
this report.

The flag is **history**: it stays `YES` after either application closes.
`Double Application Detail` names each other application and what became of
it, e.g. `Also open: TRI job 17092 (FY26, submitted 28 Jul 2026, interview:
PENDING)` or `Also applied: TRI job 17092 (FY26, submitted 28 Jul 2026) —
rejected at interview on 01 Sep 2026`. When one half is rejected, the other
half is also embargoed (see above).

A candidate the List cannot judge (no List, or not in it) falls back to
counting this report's own rows, with the detail `on more than one row of this
report`.

---

## Filename convention

The PDF loader is strict about filenames. Each PDF must be named:

```
{candidate_number}_{role}_assignment.pdf
```

Where:
- `candidate_number` is one or more digits (e.g. `12345`)
- `role` is exactly one of: `LTC`, `TFO`, `TRI`, `TFO TRI` (uppercase). `TFO TRI`
  sits the same written paper as `TRI`; `TFO_TRI` is accepted as an alternative
  spelling and normalised to `TFO TRI`
- The suffix is literally `_assignment.pdf`

The suffix is `FILENAME_SUFFIX` at the top of `src/pdf_loader.py`, if it ever
needs to change.

Word and Pages submissions are read too. They are graded normally but flagged in
the `File Format` column, because the interviewers cannot open them.

The loader will refuse to process anything that doesn't match — no quiet
guessing. If you need to rename a batch in PowerShell:

```powershell
Get-ChildItem input\essays\*_assesment.pdf |
  Rename-Item -NewName { $_.Name -replace '_assesment\.pdf$', '_assignment.pdf' }
```

---

## How the code is organised

Each module has one job:

- **`campaign.py`** — which financial year a run belongs to, and the FY ⇄ year
  conversion the report uses.
- **`pdf_loader.py`** — scans the essays folder, parses filenames, dedups by
  (candidate, role), extracts text from each PDF.
- **`text_extractors.py`** / **`ocr.py`** — PDF, Word and Pages text extraction.
  A large PDF yielding almost no text, or one whose font mapping is broken, falls
  back to OCR; only if OCR *also* fails is the submission rejected.
- **`essay_grader.py`** — handles everything API-related: building the
  Claude client with custom HTTP settings, calling the API in streaming
  mode with retries, parsing the JSON response.
- **`plagiarism_checker.py`** — pairwise plagiarism screen. Cheap-first:
  every pair is compared locally (5-word shingle overlap + TF-IDF cosine,
  pure Python, no API cost); only pairs crossing a threshold are sent to
  Claude for a verdict (`confirmed` / `suspicious` / `likely_coincidence`)
  with quoted evidence. High-risk matches downgrade `Priority Interview`
  to `Maybe` (never upgrades — `Do Not Interview` stays).
- **`grading_cache.py`** — the incremental cache: what to grade, what to reuse,
  and why. `classify()` is the single source of truth for that decision, so
  `--dry-run` can never disagree with what a real run would do.
- **`recruitment_list.py`** — reads the List export: submission dates, declared
  financial year, and each application's decisions.
- **`embargo.py`** — the six-month re-application rule. Pure functions over the
  applications; it never touches the cache.
- **`report_writer.py`** — writes the four-sheet Excel report with
  classification/risk-based colour coding.
- **`progress.py`** — the progress bar for the two long Claude loops. Presentation
  only, and it draws nothing at all when the output is not a terminal.
- **`main.py`** — orchestrates the five steps in order. No business logic
  lives here.

### Why streaming + retries + custom HTTP client

Earlier iterations of this project failed in interesting ways on certain
home networks: WinError 10054 (connection forcibly closed),
mid-stream `httpx.ReadError`, `ReadTimeout`. The current code uses three
defensive measures stacked together:

1. **Streaming mode** — reads the response incrementally instead of
   waiting on a single long TCP read, which avoids the long-pending-read
   failure mode common on Windows networks with TLS-inspecting middleboxes.
2. **Retry loop** — catches transient connection errors (both Anthropic SDK
   wrapped exceptions and raw httpx exceptions) and retries with
   exponential backoff up to 4 attempts. Auth errors, JSON errors, and
   bad-request errors are NOT retried — those won't get better with time
   and would just hide real bugs.
3. **Custom httpx client** — HTTP/2 disabled (more forgiving on hostile
   networks), explicit longer timeouts (180s read timeout, since a
   4000-token grade can legitimately take 60+ seconds).

### JSON extraction

Claude sometimes wraps responses in markdown code fences. Sometimes it adds
preamble text. On borderline assessments it has been observed to produce
*two* JSON objects with markdown commentary between them (initial verdict,
then a self-corrected verdict). `_extract_first_json_object` in
`essay_grader.py` handles all of these by scanning for the first balanced
`{...}` pair, correctly tracking braces inside string literals.

We deliberately take the **first** JSON object. When Claude self-corrects,
the corrected verdict is sometimes the better one — but consistency matters
more than catching occasional improvements, and your manual review process
should catch borderline-looking grades anyway.

---

## Configuration knobs

In `src/essay_grader.py`, top of file:

- `DEFAULT_MODEL` — currently `claude-sonnet-5`. Changing it invalidates
  every cached grade, because the cache is keyed on the model as well as
  the rubric — run `--dry-run` first to see what a change would cost.
- `MAX_TOKENS` — currently 24000. On Sonnet 5 this covers adaptive thinking as
  well as the answer, so it needs far more headroom than the ~5000 tokens a
  verdict uses on its own. It is a ceiling, not a reservation — unused tokens
  cost nothing. Bump it if you start seeing "Unterminated JSON object" errors,
  which mean the response was cut off.
- `MAX_RETRIES` — currently 4. Total backoff is 2+4+8+16 = 30 seconds
  before giving up.

In `src/plagiarism_checker.py`, top of file:

- `LEXICAL_SCREEN_THRESHOLD` / `SEMANTIC_SCREEN_THRESHOLD` — currently
  0.05 / 0.50. Pairs crossing either go to Claude for a verdict. Raise them
  if too many innocent pairs are being reviewed (each review is a small API
  call); lower them to cast a wider net.
- `LEXICAL_HIGH_THRESHOLD` — currently 0.20. Verbatim overlap above this is
  treated as High risk even if Claude equivocates.

Run the unit tests (no API calls, <1s) with:

```powershell
python -m unittest discover tests
```

### Incremental runs / grading cache

The pipeline keeps a cache at `output/grading_cache.json` so repeated runs only
grade **new or edited** essays instead of the whole folder — the expensive part
(one Claude call per essay) is skipped for anything unchanged. The plagiarism
screen still runs across the **full** corpus every time (it's local and free),
and the Excel report is always rebuilt from the complete set.

- The cache needs no setting up; `--roles`, `--fy` and `--report-only` only
  narrow what a run does, they are never required.
- Reuse is keyed on the **file bytes**, not the extracted text. If the PDF is
  unchanged the candidate did not resubmit, however our extraction code may have
  changed since. Re-reading files is opted into deliberately, by bumping
  `EXTRACTOR_VERSION` in `src/text_extractors.py`.
- It stores each essay's text as well as its grade, so a candidate whose PDF is
  later removed from `input/essays/` still appears in the report and is still
  compared for plagiarism.
- Entries are keyed on **campaign, candidate and role**, so a candidate
  re-applying in a later campaign gets a new entry rather than overwriting the
  earlier grade.
- **Editing `config/essay_prompt.txt` regrades everything automatically** — the
  cache stores a hash of the rubric and invalidates itself when it changes. The
  model is part of that hash too.
- To force a full regrade for any other reason, delete `output/grading_cache.json`.
  Prefer `--dry-run` first: on a 154-essay corpus that decision is worth
  a couple of hundred pounds.

A run that adds ~20 essays on top of 80 already cached costs roughly a fifth of a
full 100-essay run (only the 20 new essays hit the grading API).

---

## Troubleshooting

### `ANTHROPIC_API_KEY not found`

The `.env` file is missing or doesn't contain the key. Check:
- File is named exactly `.env` (not `.env.txt`)
- File is at the project root, not in `src/`
- Line is `ANTHROPIC_API_KEY=sk-ant-api03-...` with no quotes or spaces

### `401 Invalid authentication credentials`

The key is being rejected. Three causes, in order of likelihood:
1. **No billing on the account.** Check
   https://console.anthropic.com/settings/billing — needs a positive balance
   and a payment method.
2. **Network is corrupting the request.** Some home networks/routers do TLS
   inspection that strips or mangles the `x-api-key` header. If the same key
   works on a phone hotspot but not on home WiFi, this is the cause. Either
   identify and disable the interceptor (router admin panel → disable
   parental controls / web filtering / "smart security"), or run through
   Cloudflare WARP (free, https://1.1.1.1/) which encrypts traffic in a way
   the home network can't inspect.
3. **Key was revoked.** Check
   https://console.anthropic.com/settings/keys — generate a new one if
   needed.

### `WinError 10054` / `httpx.ReadError` / `ReadTimeout`

All variants of "the network killed the connection." The retry loop will
recover from occasional ones automatically. If they happen on every essay,
your network is hostile to long-streaming TLS connections. Same fixes as
the 401 case above: phone hotspot, Cloudflare WARP, or fix the router.

### `Could not parse JSON from Claude's response`

The response either had no JSON in it (Claude refused to grade for some
reason, usually content-policy related) or was truncated. The full raw
response is in the error message — read it. If truncated, bump `MAX_TOKENS`
in `essay_grader.py`. If Claude refused, look at the essay content.

### `PDF '...' yielded only X chars of text`

The PDF is scanned or image-based, **and OCR could not recover it either** —
OCR is tried automatically before this error is raised. If the message says OCR
is unavailable on this machine, install the OCR dependency; otherwise ask the
candidate to resubmit as a text PDF.

### Pipeline runs but produces wrong-looking grades

Almost certainly a prompt issue, not a code issue. Look at the rationale
column in the report — Claude usually explains its reasoning. If the
reasoning is consistently wrong (e.g. failing to distinguish competency
headings from observable behaviours), the rubric in
`config/essay_prompt.txt` needs tightening.

---

## What's next

Phase 2 of the project is RAG (Retrieval-Augmented Generation): feeding
human override decisions back into a vector database so future grading
prompts include calibration examples from past similar essays. That work
lives in **essaygrader3** when ready. The override columns in the report
exist precisely to support this — fill them in for any grades you disagree
with, and they'll feed the next iteration.

Don't start RAG work until you've used essaygrader2 for a few weeks and
accumulated 15+ override entries. Less than that and retrieval has nothing
useful to retrieve.

---

## Cost notes

Grading runs on Sonnet 5, at roughly 5x what the original Haiku 4.5 costing
assumed (~$0.02/essay). Budget on that basis and check current pricing before
any large batch.

**Run `--dry-run` before any rubric, model or extractor change.** It prints
exactly how many essays would be graded, and why, without spending anything —
which is the difference between a £3 run and a £150 one on a 154-essay corpus.

`--report-only` rebuilds the workbook from cached grades for the cost of the
plagiarism screen alone (a couple of calls), so picking up a *reporting* change
never means paying to regrade.

The plagiarism screen itself is free (local computation); each pair that
crosses a screening threshold adds one small Claude call (~$0.01). In a
clean batch that's usually zero to a handful of pairs, not all n².
