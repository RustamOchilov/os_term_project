CFLAGS = -Wall -pthread

all: server worker client

server: src/server.c src/proto.c src/proto.h src/journal.h
	gcc $(CFLAGS) -o server src/server.c src/proto.c

worker: src/worker.c src/proto.c src/proto.h
	gcc $(CFLAGS) -o worker src/worker.c src/proto.c

client: src/client.c src/proto.c src/proto.h
	gcc $(CFLAGS) -o client src/client.c src/proto.c

clean:
	rm -f server worker client
