## P3 data: The browse map is a pickle, read by unpickling
Where: `shared/indexer.py::Indexer._build` (writes `browse_map.pkl`), `shared/search_engine.py` and `shared/editions_indexer.py` (read it)

The main index's browse map is written with `pickle.dump` and read with `pickle.load`. Unpickling
runs code chosen by whoever wrote the file. A locally built map is the app's own; a downloaded one
(the prebuilt index, `shared/index_package.py`) is read only after a signed list, the parts'
SHA-256 and the package's FILES.json have authenticated it, so it is not open to a replaced
download. Still, a data file should not need that chain to be safe to read. Fix sketch: write the
map as JSON (or a small SQLite table) beside the index, read either form during one release,
then drop the pickle.
