CC      := gcc
CFLAGS  := -std=gnu11 -Wall -Wextra -Werror -pthread -O2
LDFLAGS := -pthread

SRCS    := main.c config.c logger.c net.c http.c cache.c upstream.c client_pool.c
HDRS    := config.h logger.h net.h http.h cache.h upstream.h client_pool.h
OBJS    := $(SRCS:.c=.o)
TARGET  := proxy

.PHONY: all clean debug tsan

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) -o $@ $(OBJS) $(LDFLAGS)

%.o: %.c $(HDRS)
	$(CC) $(CFLAGS) -c $< -o $@

debug: CFLAGS := -std=gnu11 -Wall -Wextra -Werror -pthread -g -O0
debug: clean $(TARGET)

tsan: CFLAGS := -std=gnu11 -Wall -Wextra -Werror -pthread -fsanitize=thread -g -O1
tsan: LDFLAGS := -pthread -fsanitize=thread
tsan: clean $(TARGET)

clean:
	rm -f $(OBJS) $(TARGET)
