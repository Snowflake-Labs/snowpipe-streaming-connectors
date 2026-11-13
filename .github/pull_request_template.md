## Summary

Describe the user-visible change and affected connectors (or shared core/tooling).

## Compatibility and release impact

- Affected connectors:
- Impact: no binary release / patch / minor / breaking
- API, configuration/defaults, delivery, runtime support, or durable identity changes:
- Migration steps (if any):

Ordinary PRs merge into main without publishing. The release version is selected separately from
the accumulated changes; before 1.0, features and breaks use a minor increment.

## Verification

- Tests run:
- Live service tests: not run / run (describe account-independent scope)
- User-visible changes recorded under `Unreleased` in `CHANGELOG.md`:
