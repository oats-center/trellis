---
title: "Declare optional dependencies"
description: "Use optional uses for additive integrations that should not block service activation."
---

# Select optional functionality

Choose the roles a participant needs from each API. For example,
`use orders { required role viewer; role editor; }` requires Viewer to
start. If the user declines Editor, they can still view orders. The caller
can check availability before offering an edit action.

Each role is approved as a whole, including any roles it includes. Select
Viewer separately when read access should still work without Editor.
`use orders;` selects nothing. Optional resources and companion requests
have their own approval decisions.
