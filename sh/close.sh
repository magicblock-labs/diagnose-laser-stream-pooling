#!/bin/bash

solana transfer \
  --from ~/.config/solana/id.json \
  83UBXmTNMXG2PEUAUtMtbeSqvAhMWgPPKFCeEoFTRF1Y ALL \
  --allow-unfunded-recipient \
  --url https://devnet.helius-rpc.com?api-key=$HELIUS_API_KEY

