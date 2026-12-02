# Code
- Ensure code does not get out of sync with comments, docstrings, documentation.
- Structure code for human readability and understanding.
- Make comments concise and to the point.
- Write function doc strings except for trivial functions.
- Prefer to use the latest available features, syntax, modules/libraries of whatever language you use if it improves code.
- Assume the reader is an expert in whatever language you are using and hates sloppiness.
- Separate computation from representation. E.g. one produce a typed result and then print it.
  Logic tests assert on results, format tests assert on rendering.
- Avoid replication of similar code: generalize and reuse functions.

# Testing
- Add unit tests for new or changed functionality.
- Run unit tests to check your work.
- Test corner cases.
