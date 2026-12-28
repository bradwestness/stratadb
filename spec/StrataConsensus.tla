---------------------------- MODULE StrataConsensus ----------------------------
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Nodes,          \* Set of replica node IDs (e.g. {"n1", "n2", "n3"})
    MaxEpoch,       \* Upper bound on monotonic epochs for bounded model checking
    MaxPos          \* Upper bound on log positions

VARIABLES
    headEpoch,      \* Authoritative PartitionHead epoch in object storage (CAS)
    headOwner,      \* Authoritative PartitionHead owner node
    headReplicas,   \* Active replica set on PartitionHead
    headActivated,  \* TRUE once headEpoch's barrier is durable on a quorum
    promisedEpoch,  \* Per-node monotonic promised epoch (A1)
    log,            \* Per-node sequence of [epoch |-> e, kind |-> "barrier"|"data", val |-> v]
    committed,      \* Set of acknowledged [pos |-> p, epoch |-> e, val |-> v]
    archived,       \* Set of A5-archived positions in object storage (A5)
    fencedSeq       \* Create-only A6 takeover fence sequence per epoch

vars == <<headEpoch, headOwner, headReplicas, headActivated,
          promisedEpoch, log, committed, archived, fencedSeq>>

Quorum(S) == { Q \in SUBSET S : 2 * Cardinality(Q) > Cardinality(S) }

TypeOK ==
    /\ headEpoch \in 1..MaxEpoch
    /\ headOwner \in Nodes
    /\ headReplicas \subseteq Nodes /\ headReplicas # {}
    /\ headOwner \in headReplicas
    /\ headActivated \in BOOLEAN
    /\ promisedEpoch \in [Nodes -> 0..MaxEpoch]
    /\ fencedSeq \in [1..MaxEpoch -> 0..(MaxPos + 1)]

Init ==
    /\ headEpoch = 1
    /\ headOwner \in Nodes
    /\ headReplicas = Nodes
    /\ headActivated = FALSE
    /\ promisedEpoch = [n \in Nodes |-> 0]
    /\ log = [n \in Nodes |-> << >>]
    /\ committed = {}
    /\ archived = {}
    /\ fencedSeq = [e \in 1..MaxEpoch |-> 0]

\* Node n promises epoch headEpoch when contacted by the authoritative owner (A1).
PromiseEpoch(n) ==
    /\ n \in headReplicas
    /\ promisedEpoch[n] <= headEpoch
    /\ promisedEpoch' = [promisedEpoch EXCEPT ![n] = headEpoch]
    /\ UNCHANGED <<headEpoch, headOwner, headReplicas, headActivated,
                   log, committed, archived, fencedSeq>>

\* Owner appends an epoch activation barrier before any data write (A4).
AppendBarrier ==
    /\ ~headActivated
    /\ Len(log[headOwner]) < MaxPos
    /\ promisedEpoch[headOwner] = headEpoch
    /\ LET entry == [epoch |-> headEpoch, kind |-> "barrier", val |-> 0] IN
       log' = [log EXCEPT ![headOwner] = Append(@, entry)]
    /\ UNCHANGED <<headEpoch, headOwner, headReplicas, headActivated,
                   promisedEpoch, committed, archived, fencedSeq>>

\* Replicate next entry from owner to follower preserving prefix match (A2).
Replicate(n) ==
    /\ n \in headReplicas \ {headOwner}
    /\ promisedEpoch[n] = headEpoch
    /\ Len(log[n]) < Len(log[headOwner])
    /\ \A i \in 1..Len(log[n]) : log[n][i] = log[headOwner][i]
    /\ log' = [log EXCEPT ![n] = Append(@, log[headOwner][Len(@) + 1])]
    /\ UNCHANGED <<headEpoch, headOwner, headReplicas, headActivated,
                   promisedEpoch, committed, archived, fencedSeq>>

\* Activate epoch once barrier is durable on a quorum (A3, A4).
ActivateEpoch ==
    /\ ~headActivated
    /\ Len(log[headOwner]) >= 1
    /\ log[headOwner][Len(log[headOwner])].kind = "barrier"
    /\ log[headOwner][Len(log[headOwner])].epoch = headEpoch
    /\ \E Q \in Quorum(headReplicas) :
         \A n \in Q : Len(log[n]) >= Len(log[headOwner])
                      /\ log[n][Len(log[headOwner])] = log[headOwner][Len(log[headOwner])]
    /\ headActivated' = TRUE
    /\ UNCHANGED <<headEpoch, headOwner, headReplicas, promisedEpoch,
                   log, committed, archived, fencedSeq>>

\* Append a data record only after activation (A4).
AppendData(v) ==
    /\ headActivated
    /\ Len(log[headOwner]) < MaxPos
    /\ promisedEpoch[headOwner] = headEpoch
    /\ LET entry == [epoch |-> headEpoch, kind |-> "data", val |-> v] IN
       log' = [log EXCEPT ![headOwner] = Append(@, entry)]
    /\ UNCHANGED <<headEpoch, headOwner, headReplicas, headActivated,
                   promisedEpoch, committed, archived, fencedSeq>>

\* Archive position p when degraded RF-1 before acknowledging (A5).
ArchiveDegraded(p) ==
    /\ Cardinality(headReplicas) = 1
    /\ p \in 1..Len(log[headOwner])
    /\ archived' = archived \cup {p}
    /\ UNCHANGED <<headEpoch, headOwner, headReplicas, headActivated,
                   promisedEpoch, log, committed, fencedSeq>>

\* Commit position p once durable on quorum (and archived if RF-1) (A3, A5).
CommitData(p) ==
    /\ headActivated
    /\ p \in 1..Len(log[headOwner])
    /\ log[headOwner][p].kind = "data"
    /\ (Cardinality(headReplicas) = 1 => p \in archived)
    /\ \E Q \in Quorum(headReplicas) :
         \A n \in Q : Len(log[n]) >= p /\ log[n][p] = log[headOwner][p]
    /\ committed' = committed \cup
         {[pos |-> p, epoch |-> log[headOwner][p].epoch, val |-> log[headOwner][p].val]}
    /\ UNCHANGED <<headEpoch, headOwner, headReplicas, headActivated,
                   promisedEpoch, log, archived, fencedSeq>>

\* Reconfigure/takeover into headEpoch + 1 via object-store CAS (A6 fence if RF-1).
BumpEpoch(newOwner, newReplicas) ==
    /\ headEpoch < MaxEpoch
    /\ newReplicas \subseteq Nodes /\ newReplicas # {}
    /\ newOwner \in newReplicas
    /\ (Cardinality(headReplicas) = 1 =>
          fencedSeq' = [fencedSeq EXCEPT ![headEpoch + 1] = Len(log[headOwner]) + 1])
    /\ (Cardinality(headReplicas) > 1 => fencedSeq' = fencedSeq)
    /\ headEpoch' = headEpoch + 1
    /\ headOwner' = newOwner
    /\ headReplicas' = newReplicas
    /\ headActivated' = FALSE
    /\ UNCHANGED <<promisedEpoch, log, committed, archived>>

Next ==
    \/ \E n \in Nodes : PromiseEpoch(n)
    \/ AppendBarrier
    \/ \E n \in Nodes : Replicate(n)
    \/ ActivateEpoch
    \/ \E v \in {1, 2} : AppendData(v)
    \/ \E p \in 1..MaxPos : ArchiveDegraded(p)
    \/ \E p \in 1..MaxPos : CommitData(p)
    \/ \E n \in Nodes, R \in (SUBSET Nodes \ {{}}) : BumpEpoch(n, R)

Spec == Init /\ [][Next]_vars

\* Invariant I3 / I4: Committed entries never disagree at the same position.
LogAgreement ==
    \A c1, c2 \in committed : c1.pos = c2.pos => c1 = c2

\* Invariant A4: Data entries only exist in epochs with an earlier barrier.
BarrierBeforeData ==
    \A n \in Nodes : \A i \in 1..Len(log[n]) :
        log[n][i].kind = "data" =>
            \E b \in 1..(i - 1) :
                log[n][b].kind = "barrier" /\ log[n][b].epoch = log[n][i].epoch

================================================================================
