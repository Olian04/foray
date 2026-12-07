#!/bin/bash
# ---foray
# secrets:
#   API_TOKEN: env:MY_API_TOKEN
# ---
curl -sf -H "Authorization: Bearer $API_TOKEN" https://example.com/health
