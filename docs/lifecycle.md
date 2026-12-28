# Hibernation reference contract

An authorized runtime attaches one resident per actor incarnation. The bounded gate admits and retires logical invocations; it does not require a single physical worker. Draining closes admissions and waits for all admitted tickets. State is committed under the active authority guard before hibernation; resident ownership is dropped only after acknowledged phase CAS. Decode must succeed before a new activation epoch is acquired. Stale tickets cannot retire a new incarnation.

An ambiguous failure keeps admissions closed; an external supervisor must read the authoritative record, reconcile state and reconstruct the resident. This API does not prove that durable mailbox items, external effects, timers or allocator resources were drained; those are runtime integration obligations. The tests observe Rust Drop, not actual OresVM heap reclamation or cross-machine recovery. No tracing collector or interpreter is introduced.
