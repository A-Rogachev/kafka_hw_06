.DEFAULT_GOAL := start

.PHONY: help start check stop

help:   ## - Выводит список команд
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-30s\033[0m %s\n", $$1, $$2}'

start:  ## - Запускает все контейнеры
	sudo docker compose -f ./part_02/docker-compose.yaml up -d --build

check:  ## - Псевдоним для команды просмотра запущенных контейнеров в docker compose
	sudo docker compose -f ./part_02/docker-compose.yaml ps -a

stop:  ## - Удаляет все контейнеры
	sudo docker compose -f ./part_02/docker-compose.yaml down -v --remove-orphans

logs:  ## - Просмотр сообщений из топика Kafka в реальном времени
	sudo docker compose -f ./part_02/docker-compose.yaml logs -f data_handler