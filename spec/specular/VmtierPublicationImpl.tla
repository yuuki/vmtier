------------------------ MODULE VmtierPublicationImpl ------------------------
\* D-1 and D-2 are canonical behaviors since #130. Keep their reachability
\* checks separate from the trace search. Neither witness adds a transition.
EXTENDS VmtierPublication

\* Remember whether the most recent step actually recorded a stale plan.
\* A retirement AFTER recording must not satisfy this witness.
VARIABLE recordedStale

StaleRecord(p) ==
    LET st == stage[p] IN
    /\ st.phase = "selected"
    /\ stage'[p].phase = "staged"
    /\ st.expected # {x.key : x \in {y \in windows :
           y.stream = st.stream /\ y.idx >= st.idx /\ y.end <= st.end}}

ImplInit == Init /\ recordedStale = FALSE
ImplNext == Next /\ recordedStale' = (\E p \in Archivers : StaleRecord(p))
ImplSpec == ImplInit /\ [][ImplNext]_<<vars, recordedStale>>

NeverStartsStale == ~recordedStale

\* D-1 requires at least two successful deletes in the same batch. A late
\* PUT left an object under a deleting key whose ledger row now disappears.
NeverBatchForgetsStored ==
    [][\A c \in Collectors :
        (Cardinality(gc[c].deleted) >= 2 /\ GcForget(c)) =>
            \A k \in gc[c].deleted : ledger[k] = "deleting" => objects[k] = Absent]_vars

=============================================================================
