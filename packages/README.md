# Packages

This repository retains only the standalone core distribution packaging under
`packages/loopx-core/`:

- [`loopx-core`](loopx-core/README.md): standalone local task execution and
  recovery with the LoopX CLI and typed control-plane runtime.

Non-core vertical extensions, plugins, and companion distributions were
extracted out of the core repository into the companion packages archive so
`loopx-core` remains strictly decoupled from optional vertical packages.
