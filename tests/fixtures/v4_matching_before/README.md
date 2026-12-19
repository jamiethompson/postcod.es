# Historical matching-loop oracle

These three Python files are verbatim copies of
`pipeline/src/pipeline/v4/engines/{evidence,ranking,projection}.py` at commit
`70cb84f92fef1e3e5a16f811732ea927f3db9596`. They are test fixtures loaded with
package-relative imports, not supported runtime engines. Keep them frozen so the
scale correction compares against the old implementation on the same source
identities, including persisted complete lineage, rather than comparing only
optimized output with itself. Shared common helpers remain production helpers;
the changes under test are the three materialization loops.
