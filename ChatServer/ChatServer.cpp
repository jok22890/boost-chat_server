#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/asio.hpp>
#include <iostream>
#include <vector>
#include <memory>
#include <algorithm>
#include <Windows.h>




namespace beast = boost::beast;
namespace websocket = beast::websocket;
namespace net = boost::asio;
using tcp = net::ip::tcp;

class Session;

class ChatRoom {
    std::vector<std::shared_ptr<Session>> sessions_;
public:
    void join(std::shared_ptr<Session> s) { sessions_.push_back(s); }
    void leave(std::shared_ptr<Session> s) {
        sessions_.erase(std::remove(sessions_.begin(), sessions_.end(), s), sessions_.end());
    }
    void broadcast(std::string msg);
};

class Session : public std::enable_shared_from_this<Session> {
    websocket::stream<beast::tcp_stream> ws_;
    beast::flat_buffer buffer_;
    ChatRoom& room_;
    std::string nickname_ = "Аноним";
    bool identified_ = false;

public:
    Session(tcp::socket&& socket, ChatRoom& r) : ws_(std::move(socket)), room_(r) {}

    void start() {
        ws_.async_accept([self = shared_from_this()](beast::error_code ec) {
            if (!ec) {
                self->room_.join(self);
                self->do_read();
            }
            });
    }

    void do_read() {
        ws_.async_read(buffer_, [self = shared_from_this()](beast::error_code ec, std::size_t) {
            if (!ec) {
                std::string data = beast::buffers_to_string(self->buffer_.data());
                self->buffer_.consume(self->buffer_.size());

                if (!self->identified_) {
                    // Первое сообщение от клиента считаем его ником
                    self->nickname_ = data;
                    self->identified_ = true;
                    self->room_.broadcast("System: " + self->nickname_ + " joined!");

                    std::cout << (const char*)u8"\033[32mПользователь " << self->nickname_ << (const char*)u8" подключился.\033[0m" << std::endl;
                }
                else {
                    // Последующие сообщения рассылаем с префиксом ника
                    self->room_.broadcast(self->nickname_ + ": " + data);
                }
                self->do_read();
            }
            else {
                self->room_.leave(self);
                std::cout << "\033[31m" + self->nickname_ + " disconnected\033[0m\n";
                self->room_.broadcast("\033[31m" + self->nickname_ + " disconnected\033[0m");
            }
            });
    }

    void send(std::shared_ptr<std::string> msg) {
        ws_.async_write(net::buffer(*msg), [self = shared_from_this(), msg](beast::error_code, std::size_t) {});
    }
};

void ChatRoom::broadcast(std::string msg) {
    auto ss = std::make_shared<std::string>(std::move(msg));
    for (auto& s : sessions_) s->send(ss);
}

// ... (остальной код main и do_accept без изменений)
void do_accept(tcp::acceptor& acc, ChatRoom& room) {
    acc.async_accept([&acc, &room](beast::error_code ec, tcp::socket socket) {
        if (!ec) std::make_shared<Session>(std::move(socket), room)->start();
        do_accept(acc, room);
        });
}

int main() {
    SetConsoleCP(65001);
    SetConsoleOutputCP(65001);
    
    net::io_context ioc;
    ChatRoom room;
    tcp::acceptor acc{ ioc, {net::ip::make_address("0.0.0.0"), 8080} };
    std::cout << (const char*)u8"Сервер запущен..." << std::endl;
    do_accept(acc, room);
    ioc.run();
    return 0;
}
