build:
	mpic++ -o main main.cpp -pthread -Wall

clean:
	rm -rf main
	rm -rf main client*_*
