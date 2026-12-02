# GraphLake's Bolt server integration

This directory vendors boltr 0.3.0. GraphLake uses the patched server behind the optional `admin` feature.

- A lazy record producer drives `PULL` and `DISCARD`. Bounded buffers and disconnect detection protect query and connection resources while clients consume results.
- Connection admission, authentication and session hooks let GraphLake apply listener limits, live authorization and leadership checks.
- Explicit transactions can keep a result pending while another statement runs. GraphLake's backend owns transaction snapshots, bounded spill, and the final model revision metadata.

The Bolt value types, PackStream codec and wire handshake come from boltr. The supported Bolt versions, source restrictions, and connection settings for GraphLake are documented in the [deployment reference](../../deploy/README.md#客户端接入).
