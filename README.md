# pointwise-delivery

Small distributed batch executor where slow partitions are covered by
temporary replicas (shadows), with an exactly-once publish protocol for the
externally visible manifest. See [DESIGN.md](DESIGN.md).

```bash
python3 -m unittest discover -s tests -v   # 23 tests, stdlib only
python3 -m executor.demo                   # 12-task batch, slow parts, crash
python3 -m executor.compare --runs 3       # cancel-old vs keep-candidate
```
