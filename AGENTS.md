# Project Instructions

OpenPoliceData (OPD) is a Python library for discovering, loading, and optionally
standardizing incident-level police data from public sources in the United States.
Data accuracy, source transparency, and compatibility with existing users are central
to this project.

Follow [CONTRIBUTING.MD](./CONTRIBUTING.MD) and [CODE_OF_CONDUCT.md](./CODE_OF_CONDUCT.md).
Use the code, tests, and configuration in the checkout as the reference for current
behavior; some examples in older documentation refer to earlier APIs or file layouts.

## AI Usage

Follow OPD's [AI Policy](./CONTRIBUTING.MD#ai-policy). AI assistance is permitted for
code, tests, docstrings, and repository documentation. A human contributor must
understand, review, and validate the submitted work.

### Human-Written GitHub Discussions

- Do not draft, rewrite, or polish issue descriptions, PR descriptions, issue or PR
  comments, or review replies. This includes the AI-use disclosure. Accessibility-only
  and translation-only tools are excepted.
- Provide factual notes, diff summaries, and explanations for the contributor to
  consider. Do not supply finished submission prose for them to paste.
- Posting human-authored text is permitted when the user authorizes the posting.
- Useful AI output may appear in a PR only as a labeled, collapsed `<details>`
  supplement. The human-written explanation, disclosure, and review evidence must
  stand on their own.

### Disclosure and Attribution

- Give the contributor the facts needed for disclosure: tool and model, affected
  portions and extent of assistance, and review and validation actually performed.
  Report an unavailable model identity as unknown rather than guessing.
- Remind the contributor that every PR must state whether AI was used and that
  they must write the disclosure themselves in the main description.
- Add a `Co-Authored-By:` trailer to each commit with AI-assisted changes or commit
  text. Use the actual tool/model and the provider's documented attribution identity;
  resolve unknown details before submission. Keep the human as Git author.
- Preserve AI attribution trailers when rewriting or squashing commits. Attribution
  trailers do not replace the issue or PR disclosure.

### Verification and Data Handling

- Verify generated code, provider details, catalog metadata, and data-processing
  assumptions against the repository and original sources. Do not invent records,
  URLs, citations, or test outcomes.
- Identify synthetic fixtures and preserve provenance and standardization mappings.
- Report tests actually run and limitations. Do not claim that a human reviewed
  output unless that review occurred; AI review is not human approval.
- Respect OPD's license, third-party attribution, and source dataset terms. Do not
  expose credentials or nonpublic data in prompts, output, or committed artifacts.

## Repository Layout

- `openpolicedata/data.py`: the `Source` and `Table` interfaces, loading, exports,
  and access to standardization.
- `openpolicedata/datasets.py` and `dataset_id.py`: dataset catalog queries and
  dataset identifier parsing.
- `openpolicedata/data_loaders/`: shared loader code and backends for ArcGIS,
  Socrata, Carto, CKAN, Opendatasoft, CSV, Excel, and HTML.
- `openpolicedata/preproc.py`, `_converters.py`, and `_preproc_utils.py`:
  standardization and category conversion.
- `openpolicedata/datetime_parser.py`, `defs.py`, `exceptions.py`, and
  `deprecated/`: date handling, shared definitions, errors, and compatibility code.
- `tests/`: unit tests, loader tests, and tests against live data sources.
- `docs/source/`: Sphinx documentation and notebooks.
- `dev/`: development requirements and release guidance.

The dataset catalog is maintained separately in
[openpolicedata/opd-data](https://github.com/openpolicedata/opd-data).
Example notebooks under `docs/source/examples/opd-examples` are a Git submodule.

## Python Code and Compatibility

- Follow the style of nearby code and aim for PEP 8, as described in the contribution
  guide. Keep changes focused; avoid unrelated formatting or refactoring.
- Respect `requires-python` and dependency requirements in `pyproject.toml`.
  Do not introduce syntax or APIs that exclude supported environments.
- Preserve public signatures, return types, defaults, and documented behavior unless
  changing them is part of the task. Follow existing patterns in `deprecated/`
  when an API transition is needed.
- Use the shared definitions in `defs.py`, including `TableType`, `DataType`,
  standardized column names, and category definitions.
- Prefer the current `date=` input in new examples; retain compatibility handling
  for deprecated `year=` inputs where applicable.
- Document public behavior with the existing NumPy-style docstrings. Explain
  non-obvious provider workarounds and the input conditions that require them.
- Use existing exception types and logging patterns. Preserve enough context to
  diagnose failures; do not broadly suppress warnings or turn failed requests into
  apparently successful empty results.

## Data Integrity and Standardization

- Preserve source records and values during ordinary loading, apart from requested
  filtering and documented formatting such as known date fields. Keep
  standardization an explicit operation.
- Retain source URLs, agency information, dataset identifiers, and other provenance
  stored on `Table` objects.
- Preserve `keep_raw` behavior and transformation mappings when changing
  standardization. Users must be able to inspect how columns and values changed.
- Do not silently discard rows, deduplicate records, or infer missing demographic
  values. Any intentional change to those behaviors needs documented semantics
  and tests.
- Check nulls, mixed types, ambiguous dates, category mappings, and multi-person
  records when relevant. Preserve distinctions among subjects, officers, incidents,
  and agencies.
- Test date boundaries, single-year requests, ranges, and multi-agency filters when
  changing selection logic. Verify that counts and loaded rows describe the same
  requested population.

## Data Loaders

- Follow the `Data_Loader` interface in
  `openpolicedata/data_loaders/data_loader.py` and the closest existing backend.
  Keep loading, counts, and year discovery consistent.
- Preserve pagination, offsets, row limits, date formatting controls, and agency
  filtering. Check for missing or duplicated records across page boundaries.
- Handle empty results, provider row limits, schema differences, unavailable data,
  and rate limits explicitly. Reuse shared helpers before adding backend-specific
  copies of filtering or parsing logic.
- Keep GeoPandas optional for library users. When changing spatial behavior, check
  both supported paths and preserve geometry and coordinate reference information.
- Reuse configured credentials, including `SODAPY_API_KEY` for Socrata. Never put
  tokens in committed code, fixtures, documentation, or logs.
- Add a regression test for a provider-specific fix. Prefer small fixtures or mocked
  responses for reproducible cases; use live checks when needed to verify actual
  provider behavior.

## Dataset Catalog Changes

- Add or correct catalog entries in `opd-data`, following that repository's
  [contribution guide](https://github.com/openpolicedata/opd-data/blob/main/CONTRIBUTING.MD).
  Library changes belong here when loading or interpretation needs to change.
- Preserve catalog compatibility, including dataset identifiers, version constraints,
  and multi-file or multi-sheet definitions.
- Use `--csvfile` to test a local catalog. Use `--use-changed-rows` for catalog edits
  when appropriate; it does not provide adequate coverage for general library changes.

## Development Environment and Dependencies

Run commands from the repository root in an isolated environment. Install the local
package and test dependencies:

```sh
python -m pip install -e .
python -m pip install -r dev/requirements-test.txt
```

The contribution guide also documents a Conda setup. Geospatial tests use additional
packages; `dev/requirements-conda.txt` lists the Conda requirements. GeoPandas is
optional at runtime even though parts of the test suite import geospatial packages.

Reuse existing dependencies where practical. If dependencies need to change, review
both `pyproject.toml` and the relevant requirements files. Keep runtime, optional,
test, and documentation requirements appropriate to their purpose.

## Testing

Use pytest and add regression coverage for changed behavior. Start with the relevant
test file or test, then broaden coverage to affected interfaces and backends.

Inspect `[tool.pytest.ini_options]` in `pyproject.toml` before running tests.
The current `addopts` enables `--runslow` and selects a local catalog at
`../opd-data/opd_source_table.csv`. Override it for a focused run when those defaults
are unsuitable:

```sh
python -m pytest -o addopts="" tests/0_unit_tests/test_dataset_id.py
python -m pytest -o addopts="" tests/0_unit_tests/test_dataset_id.py::test_parse_str
```

Clearing `addopts` removes the local catalog override and the default slow-test
flag. It does not make tests offline: importing OPD can fetch the catalog, and some
tests access live services even under directories named `unit`.

For a local catalog and source-specific dataset checks:

```sh
python -m pytest -o addopts="" tests/2_many_source_testing --csvfile="../opd-data/opd_source_table.csv" --source "Chicago"
```

Custom options are defined in `tests/conftest.py`. Use `--runslow` when very slow
tests are needed. The hook skips `veryslow` tests without that option; the `slow`
marker alone does not skip a test. Check how a selected test uses `--source` and
other options rather than assuming every test honors them.

The full suite is `python -m pytest`; it can take a long time and depends on many
external services. Distinguish reproducible code failures from provider outages,
rate limits, and changed source data. Do not hide a regression by weakening an
assertion or adding a skip without investigating the cause.

Review file changes after live dataset tests. Outage-tracking helpers can update
`outages.csv` in a sibling `opd-data` checkout. Report which tests ran, failures,
and any coverage limited by missing dependencies, network access, or unavailable data.

## Documentation and Code Quality

- Update relevant docstrings and `docs/source/` when public behavior changes.
  Add a `CHANGELOG.md` entry for a user-visible change when appropriate.
- Follow the documented `opd-docs` environment setup in `CONTRIBUTING.MD` and
  `docs/requirements.yml`. Documentation dependencies are also listed in
  `docs/requirements.txt`.
- Initialize the examples submodule when needed with
  `git submodule update --init --recursive`.
- Build documentation with
  `python -m sphinx -b html docs/source docs/_build/html`.
  Inspect notebook execution settings and investigate warnings relevant to the change.
- Follow any formatter or linter configuration present in the checkout. The current
  repository does not define a mandatory formatter or lint command; do not introduce
  one or reformat the project as part of an unrelated change.

## Commits and Pull Requests

- Keep commits and pull requests focused on related changes.
- Follow the contribution guide's pull request workflow against `main`.
  Maintainer review is required; do not merge a pull request containing your own commits.
- Supply factual notes about the problem, resulting behavior, compatibility implications,
  and validation so the contributor can write the PR description. Follow the
  [AI Policy](./CONTRIBUTING.MD#ai-policy) for discussions, disclosure, and attribution.
- Report test results accurately, including checks that could not run. Do not invent
  author identities, contribution credit, or claims of human review.
