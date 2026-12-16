# Anneal verification evidence, 2026-12-16

- Official cargo-anneal 0.2.0-alpha.18, pinned release archive SHA-256
  6f5c841a7b2cddada1d3663f88cf8001212da41b31d082b90ed6f9f8881e63b7.
- No untainted receipt: strict verification stopped at elaboration sandbox
  setup. The bubblewrap loopback NETLINK_ROUTE socket was denied, and the
  Landlock ABI probe returned ENOSYS.
- A local-alpha run on the reviewed production helper and authored proof
  returned exit 0 with status tainted_selected_unit_verified, taint
  unsandboxed_elaboration, sandbox none. This is not production assurance.
- Scope: only keep_subscription, pointer-free MIR Profile v1, edition 2021,
  x86_64-unknown-linux-gnu. Universal 64-bit unsigned arguments and Boolean,
  with no sampled numeric bound. The model records exact Boolean return,
  termination, and fault-freedom.
- The receipt binds src/delivery.rs SHA-256
  603e90ed6d13c7decbe6f0960018335e9d4f949b333274a0be47874f25ea330e.
- Proof.verify has exact type Expected.claim (UnitTheorem). NDJSON comparator
  and con-ron replayed 2,441 declarations with zero sorries; the receipt
  lists only Quot.sound and propext as axioms. The offline artifact check
  verified 49 file digests.
- Non-vacuity mutation: change delivered < maximum to delivered <= maximum
  in an isolated copy. The unchanged proof rejected the positive-cap MIR
  return step with exit 1 and proof_failed; no unrelated proof errors.
  Ordinary Rust confirms that delivered=maximum=1 returns false in production
  and true in the mutant for both values of unsub.
- Production receipt SHA-256:
  27b4399b93bd7a036681617b996104da65b30812f36abf8f375df68fdd24c2ec.
- Mutant receipt SHA-256:
  6b9c988ca229e9e872245f3f56b91b0bb036b1786791837209d7df17dd6a7cc8.

No changes to the source file were needed. Use the strict verifier on a
Linux host that can supply the required containment. The UNSUB parser,
counter updates and their synchronization, and the full broker remain
outside this selected theorem.
