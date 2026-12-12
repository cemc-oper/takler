# Summary receiver reference

The tests below used the unmodified client, tests and summary extension from Takler `16e11efc9b09` on Linux x86_64 with CPython 3.14.3 and Rust 1.99.1. The original `native/summary/Cargo.lock` has SHA-256 `49df231f7bc9095719239cfea59b6515fe072324002f185ca282c5c01f5f18bb`. It resolves PyO3 0.27.2, serde 1.0.228, serde_json 1.0.145 and indexmap 2.14.2. Maturin 1.10.2 builds with the lock enabled, thin LTO and one release codegen unit.

The repository-root command `uv build --offline --wheel native/summary` produced `takler_summary_kernel-0.1.0-cp314-cp314-linux_x86_64.whl`. Keep the wheel outside the checkout for the old/new client comparison.

| Check | Before workspace migration |
| --- | --- |
| `tests/unit/client/test_summary_transport.py` without the extension | 28 passed, 1 skipped |
| The same file plus `tests/unit/client/test_summary_native.py` with the wheel installed | 378 passed, 1 skipped |
| The three-node Unicode page in `test_summary_native.page` through `RawTransport` | API 1, one native page, zero fallback pages, same snapshot as `PureClient` |

The skip is the HTTP-only content-type check on gRPC. These checks exercise decoding and transport behavior, not production capacity.

## Workspace verification

After moving the lock to the workspace root, rerun the wheel build and install in a disposable environment. Run `python native/tools/reference/summary.py native` in a new process. Uninstall the wheel and run `python native/tools/reference/summary.py python`. Both modes returned the same three paths and the installed mode confirmed one native page with zero fallbacks. The native and transport suites repeated the 378/1 and 28/1 results above. No second lock appeared in the member directory.
## Extracted client comparison

Run `python native/tools/reference/compare_receivers.py OLD.whl NEW.whl` with the trusted CPython 3.14 wheels. Each subprocess verifies the module origin, then exercises the same pure Python reference and native cases. The original wheel (SHA-256 prefix `ea9b93fea290`) and the candidate from `d46b1c3d43ec` (`cc46c621a739`) each passed 378 tests and skipped one. Both probes counted one native and zero fallback pages.

These checks include strict wire errors, generation membership, duplicate unescaped keys, Unicode, cross-page scope and ordering, the old plus new view budget, cancellation, supersession and constructor failure. Each receiver must retain the prior snapshot or leave it unset after failure. This comparison uses local inputs. Service and transport combinations are exercised separately.
