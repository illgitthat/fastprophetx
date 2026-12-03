# Agent guidance

## This repository is public

Everything written here is public: code, comments, docs, commit messages,
branch names, pull request titles, descriptions and review comments.

- Describe a change in terms of this library and the API it wraps: what the
  API does, what the library did before, what it does now, how it was tested.
- Never mention who uses the library or how: no downstream applications or
  private repositories, no hosts or infrastructure, no strategies, positions,
  results, costs or account details, and nothing from private conversations
  or planning.
- Give a neutral reason for a change ("the API added X", "this call was slow
  under load", "the default did not allow Y"). If the real motivation is a
  private need, state the general problem it is an instance of.
- Measurements are fine when they describe the API or the library (message
  sizes, latency of a call, test counts). Leave out where, for whom and for
  what they were taken.
- Examples, fixtures and logs must not contain account ids, order ids, keys,
  or real order activity. Public market data is fine.
- Before opening or editing a pull request, reread its title, body and every
  commit message for the points above.
