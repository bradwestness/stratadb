-------------------------- MODULE StrataProfileSwitch --------------------------
EXTENDS Naturals

CONSTANTS
    MaxEpoch        \* Upper bound on monotonic partition epochs

VARIABLES
    profile,        \* "object" | "memory-object" | "full"
    epoch,          \* Strictly monotonic PartitionHead epoch
    sealedTarget,   \* "none" | "object" | "memory-object" | "full"
    folded,         \* TRUE once committed prefix through ProfileSeal is in SST manifest
    logDeviceZones  \* Count of distinct live zones hosting log devices

vars == <<profile, epoch, sealedTarget, folded, logDeviceZones>>

Profiles == {"object", "memory-object", "full"}

TypeOK ==
    /\ profile \in Profiles
    /\ epoch \in 1..MaxEpoch
    /\ sealedTarget \in Profiles \cup {"none"}
    /\ folded \in BOOLEAN
    /\ logDeviceZones \in 0..3

Init ==
    /\ profile = "object"
    /\ epoch = 1
    /\ sealedTarget = "none"
    /\ folded = TRUE
    /\ logDeviceZones \in {0, 2, 3}

\* Commit LogRecord::ProfileSeal only when PROFILE_PREREQUISITES hold.
CommitProfileSeal(target) ==
    /\ sealedTarget = "none"
    /\ target \in Profiles /\ target # profile
    /\ epoch < MaxEpoch
    /\ (target = "full" => logDeviceZones >= 2)
    /\ sealedTarget' = target
    /\ folded' = FALSE
    /\ UNCHANGED <<profile, epoch, logDeviceZones>>

\* Fold committed mutations through ProfileSeal into durable SST manifest.
FoldToManifest ==
    /\ sealedTarget # "none"
    /\ ~folded
    /\ folded' = TRUE
    /\ UNCHANGED <<profile, epoch, sealedTarget, logDeviceZones>>

\* CAS-update PartitionHead in-place keeping same partition_id and bumping epoch (R1).
PublishHeadCas ==
    /\ sealedTarget # "none"
    /\ folded
    /\ epoch < MaxEpoch
    /\ profile' = sealedTarget
    /\ epoch' = epoch + 1
    /\ sealedTarget' = "none"
    /\ UNCHANGED <<folded, logDeviceZones>>

Next ==
    \/ \E t \in Profiles : CommitProfileSeal(t)
    \/ FoldToManifest
    \/ PublishHeadCas

Spec == Init /\ [][Next]_vars

\* Invariant R1: Full profile never activates without >= 2 distinct log-device zones,
\* and head profile only transitions after folding through ProfileSeal.
ProfileSwitchSafety ==
    /\ (profile = "full" => logDeviceZones >= 2)
    /\ (sealedTarget = "none" => folded)

================================================================================
