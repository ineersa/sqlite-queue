#!/usr/bin/env bash
set -euo pipefail

# The reviewed revision or merged base may have changed composer.lock since setup.
bash --noprofile --norc "$HATFIELD_PROJECT_ROOT/.hatfield/task-hooks/setup.sh"
exec castor qa
