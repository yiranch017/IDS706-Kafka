.PHONY: up down test evaluate verify logs
up:
	docker compose up --build -d --wait
down:
	docker compose down
test:
	python3 -m unittest discover -s tests -v
evaluate:
	python3 -m scripts.evaluate
verify:
	docker compose exec -T dashboard python -m scripts.verify_live --seconds 310
logs:
	docker compose logs -f producer storage analytics
