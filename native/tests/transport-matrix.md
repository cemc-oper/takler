# Live Summary matrix

Run `python -m native.tools.reference.matrix OLD.whl NEW.whl` with the two trusted wheels in [the client comparison](summary-baseline.md). The tested server code was `87fd688698f8` on Linux x86_64 with CPython 3.14.3. Each row ran in a fresh process, used a separate local server and requested the same four-node snapshot. Only the test's target byte size was reduced to get one node per page. Each client then received a suspension delta and queried live detail. The old snapshot stayed unchanged.

| Server | Receiver | Wire | Native pages | Fallback pages | Pure pages |
| --- | --- | --- | ---: | ---: | ---: |
| python | python | http | 0 | 0 | 4 |
| python | python | grpc | 0 | 0 | 4 |
| python | old | http | 4 | 0 | 0 |
| python | old | grpc | 4 | 0 | 0 |
| python | new | http | 4 | 0 | 0 |
| python | new | grpc | 4 | 0 | 0 |
| rust | python | http | 0 | 0 | 4 |
| rust | python | grpc | 0 | 0 | 4 |
| rust | old | http | 4 | 0 | 0 |
| rust | old | grpc | 4 | 0 | 0 |
| rust | new | http | 4 | 0 | 0 |
| rust | new | grpc | 4 | 0 | 0 |

The native counts come from the kernel actually used by QueryClient. Pure counts come from decoded page replies with the extension unavailable. All twelve cases passed. Zero fallback pages apply to these canonical live requests. Noncanonical inputs and error paths are covered by the differential client suite.
