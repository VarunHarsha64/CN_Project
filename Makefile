compile:
	g++ -std=c++11 -Wall -o receiver rec.cpp
	g++ -std=c++11 -Wall -o sender send.cpp
	g++ -std=c++11 -Wall -o forwarder forwarder.cpp

clean:
	rm -f receiver sender forwarder