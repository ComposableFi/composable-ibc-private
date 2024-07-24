POSTFIX="local"

cp target/wasm32-unknown-unknown/release/icsxx_ethereum_cw.wasm icsxx_ethereum_cw_$POSTFIX.wasm
is_correct_version=$(wasm-opt --version | grep "version_105")
if [ -z "$is_correct_version" ]; then
  echo "Please install the correct version of wasm-opt (version 105)"
  exit 1
fi
wasm-opt icsxx_ethereum_cw_$POSTFIX.wasm -o icsxx_ethereum_cw_$POSTFIX.opt.wasm -Os
base64 -i icsxx_ethereum_cw_$POSTFIX.opt.wasm -o contract-data-$POSTFIX.txt

echo "Code id:"
sha2 -256 -q icsxx_ethereum_cw_$POSTFIX.opt.wasm
