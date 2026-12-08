# Offline-first POS ledger

The ledger records store activity from terminals that can keep taking payments while offline.

## Language

**Terminal sync**

A cycle in which a terminal sends journal events to the ledger and checks for later decisions on pending events. A terminal with a device witness also refreshes its gift-card allowances during the cycle.

**Pending outcome**

The ledger has durably received an event and is waiting for a dependency before it can reach a final decision. The terminal checks for that decision in a later sync cycle.
