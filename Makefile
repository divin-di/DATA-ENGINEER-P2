.PHONY: install test demo
install:
	python -m pip install -r requirements.txt
test:
	python -m unittest discover -s tests -v
demo:
	python -m recon.demo --count 5000
