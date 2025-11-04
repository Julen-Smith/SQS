BUILD=docker compose build
UP=docker compose up
UPD=docker compose up -d
SH=docker compose exec


all:
	$(BUILD) dlq_almost_sounds_cool
	$(UPD) dlq_almost_sounds_cool
	$(SH) dlq_almost_sounds_cool bash	

dlq:
	$(BUILD) DQL_almost_sounds_cool
	$(UPD) DQL_almost_sounds_cool
	$(SH) DQL_almost_sounds_cool bash	

visibility_timeout:
	$(BUILD) visibility_timeout
	$(UPD) visibility_timeout
	$(SH) visibility_timeout bash	

std_vs_fifo:
	$(BUILD) std_vs_fifo
	$(UPD) std_vs_fifo
	$(SH) std_vs_fifo bash	

clean:
	@echo "Not implemented yet"

fclean:
	@echo "Not implemented yet"

localstack:
	docker compose build localstack
	docker compose up -d localstack



