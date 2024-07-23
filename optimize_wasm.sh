POSTFIX="local"

#cp ~/work/cf_guest_cw_2.wasm icsxx_ethereum_cw_$POSTFIX.wasm
cp target/wasm32-unknown-unknown/release/icsxx_ethereum_cw.wasm icsxx_ethereum_cw_$POSTFIX.wasm
./binaryen-version-105/bin/wasm-opt icsxx_ethereum_cw_$POSTFIX.wasm -o icsxx_ethereum_cw_$POSTFIX.opt.wasm -Os
#base64 -i icsxx_ethereum_cw_$POSTFIX.opt.wasm -o contract-data-$POSTFIX.txt
#perl -0777 -pe 'BEGIN{ local $/; open my $f, "<", "contract-data-'"$POSTFIX"'.txt"; $replacement = <$f>; $replacement =~ s/^\s+|\s+$//g ; close $f } s/<CODE>/$replacement/gs' msg_contract.template.json > msg_contract.json
#cp msg_contract.json ../composable-testnet

echo "Code id:"
# sha2 -256 -q icsxx_ethereum_cw_$POSTFIX.opt.wasm
