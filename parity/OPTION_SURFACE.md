# CLI and top-level configuration surface

This supplemental acceptance inventory is **not** the 137 fixed operational checks, and the counts must not be added to them. Place option_surface.py and config_surface.py alongside parity.py and the pinned inventory.json. It uses the same Linux, Python and OpenSSL prerequisites.

    python3 -B option_surface.py --oracle-only --report report-options-go.json
    python3 -B option_surface.py --rust ../target/debug/nats-server --report report-options.json
    python3 -B option_surface.py --surface cli --rust ../target/debug/nats-server
    python3 -B option_surface.py --surface config --rust ../target/debug/nats-server

## Scope and interpretation

- All 65 CLI registration names, including aliases: 58 ordinary validation invocations with -t and fixture files, five help/version banner invocations, and two live reload invocations. The reload target is always a freshly launched child PID; no process discovery, global signal, or system service is used. The original client must survive and a fresh one must see the new maximum payload.
- All 101 top-level names from the official configuration parser's 76 switch groups. One legal example per group is exercised with every alias using -t. The test compares successful validation and its reported SHA-256 digest, not just whether an option appears in help. Settings requiring another option include the minimal supporting configuration from config_surface.py.
- MATCH is only for the specific fixture. For example, a named cluster and a cluster with an omitted name have different semantics. The CLI cluster and route fixtures intentionally use the valid Go default name behavior. The configuration cluster fixture explicitly supplies a name. Anonymous-cluster rejection is not evidence that the whole routing protocol is absent.
- DIFFERENT means observable evidence differs after the command completed; one example is returning the regular validation message instead of the special reload confirmation. CANDIDATE_ERROR includes rejected valid fixtures or missing output. ORACLE_ERROR means the fixture or reference failed and no candidate success can be inferred.
- Neutral fixtures are enumerated in the JSON report: they set a field to an empty list/map/string or false, such as an empty operator list or a disabled sentinel. These check name recognition only. A nonempty default sentinel requires an actual trusted account context; this inventory does not create or copy operator or user tokens. No activated external resolver, remote log service, or live trusted-key deployment is assumed.
- Nested field permutations, production policy, output equivalence beyond the listed projections, real log destinations and reloadability of every combination remain separate requirements. Never advertise unsupported options merely to match the help text.

The release inventory in inventory.json contains upstream line numbers for each registration and switch group. The report identifies the inventory, both supplemental scripts, the shared harness and the frozen candidate by SHA-256.

## Runtime checks and report

The following two commands add a runtime projection for six alias groups and render a cross-reference to the official source lines. Run both comparisons on the same build. A nonzero differential result still creates the report for inspection.

    python3 -B alias_runtime.py --rust ../target/debug/nats-server --report report-aliases.json
    python3 -B option_report.py report-options.json report-aliases.json report-options.md

The 13 runtime probes require a real effect: subject remapping, the selected HTTP monitor port, creation and recovery in the specified temporary file store, correct process ID file, a designated system account responding to health requests, or the absence of a system account and service. The report refuses mixed binaries, partial validation matrices and failed reference fixtures. These 13 effect checks overlap the name inventory and are not added to the 137 fixed checks.
