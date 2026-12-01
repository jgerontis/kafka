# Apache Kafka PR 17822 diagnostic

This branch is evidence only. It does not integrate the upstream change and
must not be merged as a backport.

On target commit `1d7f21a201448f0cf04f1d401bca1a5f86141a25`, cherry-picking
upstream merge `e4c00346793f93bf358acbf85da4bc18c916eb2a` produced four
content conflicts and a modify/delete conflict for the absent
`ProducerIdExpirationTest.scala`. The cherry-pick was aborted.

The saved RePatch output snapshot contains none of the five upstream PR paths.
It contains other files, but no run metadata establishing the complete output
or its baseline. Its lack of conflict markers is therefore not evidence that
the upstream patch was applied. No source changes have been copied to this
branch and no integration tests have been run.

- [Upstream PR](https://github.com/apache/kafka/pull/17822)
- [Saved output snapshot](https://github.com/AdamoHamou/CS789-SoftwareReeingeering-Group3/tree/main/repatch-runs/josh/pr-17822-output-files)
- [Final report](https://github.com/AdamoHamou/CS789-SoftwareReeingeering-Group3/blob/main/FInalReport/FinalReport.tex)
