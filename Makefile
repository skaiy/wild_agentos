# Developer entry points. `make quickstart` is the ten-minute path.
.PHONY: quickstart doctor docs-drift build test echo-test mint-token

NATIVE_ENV = . ./scripts/native_build_env.sh && wao_prepare_native_build_env

quickstart:
	./scripts/quickstart.sh

doctor:
	$(NATIVE_ENV) && cargo build --locked --bin wild-agent-os-core && ./target/debug/wild-agent-os-core doctor

docs-drift:
	./scripts/check_docs_drift.sh

echo-test:
	python3 scripts/test_local_echo_llm.py
	./scripts/test_mint_local_token.sh

mint-token:
	./scripts/mint_local_token.sh

build:
	$(NATIVE_ENV) && cargo build --locked --workspace

test:
	$(NATIVE_ENV) && cargo test --locked --workspace
