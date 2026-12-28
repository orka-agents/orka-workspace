# Contributing

Use the Go version and toolchain pinned in `go.mod`. This repository has two
main modules. The root module contains shared APIs, the SDK, and conformance tests.
`providers/` contains provider implementations and their backend dependencies.
The live Substrate proof in `hack/external-substrate-e2e` is a third, separate
module that imports both; `make check` builds and tests it too.

Run `make check` before sending a change. It builds and tests both modules,
checks formatting, `go vet` and `golangci-lint`, checks dependency boundaries,
and verifies that committed CRDs and deepcopy methods match fresh generation.
`make generate manifests` updates generated files using controller-gen v0.20.0.
Both tools are pinned in the `Makefile` and installed into the ignored `bin/` directory.

Shared code must not depend on Orka, provider implementations, or backend client
libraries. Providers must not import Orka or another provider. The boundary
check includes test imports and transitive dependencies.

Code every provider needs lives in `providers/internal/kit`: the journal, the
reconcile pass, admission, protection and binary setup. A provider supplies
only its native effects through `kit.Driver`. Put provider contract tests in
`kit/kittest` so one suite covers them all. Files under a provider's `testdata/`
named `persisted-*.json` were written by released code; never regenerate them.

Lint rules live in `.golangci.yml`. Model a choice between outcomes as a typed
enum, or as a sealed interface marked `//sumtype:decl` when the variants carry
different data; the linters then reject a switch that misses a case. Return
`kit.ErrPending` from a step that must run again rather than a separate boolean.
Split a function rather than raise a complexity limit. A `//nolint` must name
its linter and give a reason.

CRD and hash fixtures under `testdata/baseline/` were captured from Orka commit
`1cd16c88b43410e0ea46463f8a39b473d8e5250e`. Keep them unchanged during extraction.
A later schema or hash change needs an explicit compatibility decision and a
migration plan before updating the fixtures.

Sign off commits with `git commit -s`. Keep patches focused and include the
verification needed to demonstrate the changed behavior. New providers must
pass the shared lifecycle conformance suite in their CI.
