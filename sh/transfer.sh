#!/bin/bash
solana transfer \
  83UBXmTNMXG2PEUAUtMtbeSqvAhMWgPPKFCeEoFTRF1Y \
  0.089994 \
  --from ~/.config/solana/id.json \
  --allow-unfunded-recipient \
  --fee-payer ~/.config/solana/id.json \
  --commitment confirmed \
  --url https://devnet.helius-rpc.com?api-key=$HELIUS_API_KEY
