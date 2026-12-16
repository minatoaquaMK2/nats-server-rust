# Anneal evidence on the cloud computer, 2026-12-16

- Version: cargo-anneal 0.2.0-alpha.18, release omnibus SHA-256
  6f5c841a7b2cddada1d3663f88cf8001212da41b31d082b90ed6f9f8881e63b7.
- Clean verification **blocked** at sandbox setup. The bubblewrap probe
  could not create a loopback NETLINK_ROUTE socket. Landlock ABI lookup
  returned ENOSYS. No clean verified receipt was produced.
- Controlled local-alpha run on our authored inputs: exit 0,
  **tainted_selected_unit_verified**. Only taint: unsandboxed_elaboration;
  Anneal's inner elaboration sandbox was not active. This result is not
  production assurance.
- Scope: production wildcard_step, x86_64-unknown-linux-gnu, Rust edition
  2021, captured pointer-free MIR Profile v1, all 16 flag combinations.
- Production source SHA-256:
  37e76b53be27bae606b63e7703784b052d9e518da2adf1a439f0fd2009d8bd83.
- Bound theorem: Proof.verify : Expected.claim (UnitTheorem). The receipt
  records exactType=true, replay=true, NDJSON comparator audit, con-ron,
  2,038 replayed declarations, zero sorries, and propext as the sole axiom.
  No claim is made about other required items in the compiler census.
- Non-vacuity control: changing only the terminal wildcard return from
  consume-the-rest to consume-one produced exit 1 and proof_failed.
  Lean rejected exactly the four present=true, tail=true combinations;
  the production file and specification were never modified by the control.
- Ordinary regression: 4 Rust matcher tests passed both before and after
  refactoring; behavior identical for 105,740 synthetic valid subject and
  subscription pairs. Not a comparison against the whole Go server.

The strict verifier script still requires actual elaborator containment and
rejects the local-alpha output. Rerun it unchanged on a host with either
bubblewrap or Landlock+seccomp support. Neither the full matcher nor NATS
wire, runtime, clustering, session, storage, or JetStream behavior has been
proven by this experiment.
