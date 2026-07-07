.PHONY: demo sync csv-demo test clean

demo:
	PYTHONPATH=src python3 -m elt_framework demo --output .local

sync:
	PYTHONPATH=src python3 -m elt_framework sync --output .local

csv-demo:
	PYTHONPATH=src python3 -m elt_framework csv-demo --output .local

test:
	PYTHONPATH=src python3 -m unittest discover -s tests -v

clean:
	rm -rf .local
