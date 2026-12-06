.PHONY: test demo benchmark clean

test:
	python3 -m unittest discover -s tests -t . -v

demo:
	python3 run_demo.py

benchmark:
	python3 run_benchmark.py

clean:
	rm -rf .runtime reports/connection-measurement.*
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
