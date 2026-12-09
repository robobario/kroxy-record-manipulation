# Contributing

Thanks for your interest! This project is developed in the open, in phases (see the plan
document referenced from the README). Please keep contributions small and reviewable, and
align them with the phase plan where possible.

## Building

You need JDK 21+ and Maven 3.8.8+:

```shell
mvn verify
```

`mvn verify` runs the unit tests plus checkstyle, SpotBugs, the license-header check and
the import-order/format checks. To fix formatting and imports automatically:

```shell
mvn formatter:format impsort:sort
```

## Conventions

- **License headers.** Every new source file needs the header from `etc/license.txt`.
  `mvn verify` fails otherwise; `mvn license:format` fixes it.
- **Vendored files.** Files copied verbatim from other projects (e.g.
  `etc/eclipse-formatter-config.xml` from Kroxylicious) keep their original copyright
  headers and are excluded from the header check. Do not strip those headers.
- **Ported code.** Code ported from Kroxylicious retains its `Copyright Kroxylicious
  Authors.` header (Apache-2.0) — do not rewrite it away.
- **Commit messages.** Use conventional-commit-style prefixes where practical
  (`feat:`, `fix:`, `refactor:`, `docs:`, `test:`, `build:`), matching Kroxylicious practice.
- **Sign-off.** Every commit must carry a `Signed-off-by:` trailer (`git commit -s`),
  certifying the [Developer Certificate of Origin](https://developercertificate.org/).
- **No `kroxylicious-runtime` / `kroxylicious-api` changes.** This project must work with
  published Kroxylicious artifacts only. If you find you need a change upstream, raise it
  with the Kroxylicious project first.
- **Fail closed.** Error handling must fail the partition/request atomically — nothing
  partial is ever emitted. New plugins and code paths inherit this rule.
