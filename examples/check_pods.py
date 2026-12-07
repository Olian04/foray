#!/usr/bin/env python3
# ---foray
# deadline: 5m
# params:
#   namespace: {default: default}
# permissions:
#   - apiGroups: [""]
#     resources: [pods]
#     verbs: [get, list]
# ---
import os

print("listing pods in", os.environ["FORAY_PARAM_NAMESPACE"])
