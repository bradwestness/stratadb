------------------------------ MODULE StrataSplit ------------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS
    Keys            \* Ordered integer keys representing keyspace range (e.g. 1..4)

VARIABLES
    parentState,    \* "Active" | "Intent" | "Sealed" | "Split"
    splitKey,       \* Pivot separating left (< splitKey) and right (>= splitKey)
    parentKeys,     \* Set of committed keys in parent partition
    leftKeys,       \* Set of committed keys visible in left child
    rightKeys,      \* Set of committed keys visible in right child
    routingVersion, \* Monotonic routing table version (1 = parent, 2 = children)
    crashed         \* Whether coordinator crashed mid-split

vars == <<parentState, splitKey, parentKeys, leftKeys, rightKeys,
          routingVersion, crashed>>

TypeOK ==
    /\ parentState \in {"Active", "Intent", "Sealed", "Split"}
    /\ splitKey \in Keys
    /\ parentKeys \subseteq Keys
    /\ leftKeys \subseteq Keys
    /\ rightKeys \subseteq Keys
    /\ routingVersion \in {1, 2}
    /\ crashed \in BOOLEAN

Init ==
    /\ parentState = "Active"
    /\ splitKey \in Keys
    /\ parentKeys = Keys
    /\ leftKeys = {}
    /\ rightKeys = {}
    /\ routingVersion = 1
    /\ crashed = FALSE

MarkSplitIntent ==
    /\ parentState = "Active"
    /\ parentState' = "Intent"
    /\ UNCHANGED <<splitKey, parentKeys, leftKeys, rightKeys, routingVersion, crashed>>

AbortBeforeSeal ==
    /\ parentState = "Intent"
    /\ parentState' = "Active"
    /\ crashed' = FALSE
    /\ UNCHANGED <<splitKey, parentKeys, leftKeys, rightKeys, routingVersion>>

\* Point of no return: commit LogRecord::Seal on parent log.
CommitSeal ==
    /\ parentState = "Intent"
    /\ parentState' = "Sealed"
    /\ UNCHANGED <<splitKey, parentKeys, leftKeys, rightKeys, routingVersion, crashed>>

\* Crash at any step before completion.
Crash ==
    /\ parentState \in {"Intent", "Sealed"}
    /\ crashed' = TRUE
    /\ UNCHANGED <<parentState, splitKey, parentKeys, leftKeys, rightKeys, routingVersion>>

\* Idempotent post-Seal roll-forward: inherit parent SST keys partitioned by splitKey and publish routing v2.
RollForward ==
    /\ parentState = "Sealed"
    /\ leftKeys' = { k \in parentKeys : k < splitKey }
    /\ rightKeys' = { k \in parentKeys : k >= splitKey }
    /\ routingVersion' = 2
    /\ parentState' = "Split"
    /\ crashed' = FALSE
    /\ UNCHANGED <<splitKey, parentKeys>>

Next ==
    \/ MarkSplitIntent
    \/ AbortBeforeSeal
    \/ CommitSeal
    \/ Crash
    \/ RollForward

Spec == Init /\ [][Next]_vars

\* Invariant I7: Zero lost, duplicated, or misrouted keys in every reachable state.
SplitAtomicity ==
    /\ (routingVersion = 1 => parentKeys = Keys /\ leftKeys = {} /\ rightKeys = {})
    /\ (routingVersion = 2 =>
          /\ leftKeys \cap rightKeys = {}
          /\ leftKeys \cup rightKeys = Keys
          /\ \A k \in leftKeys : k < splitKey
          /\ \A k \in rightKeys : k >= splitKey)
    /\ (parentState = "Split" <=> routingVersion = 2)

================================================================================
