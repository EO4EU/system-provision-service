import logging
import socket

HOST = "0.0.0.0"
PORT = 8080
BACKLOG = 5

def health_check_server():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
        try:
            server_socket.bind((HOST, PORT))
            server_socket.listen(BACKLOG)
            logging.info('TCP thread listening to connections...')
        except Exception as e:
            logging.error(f"Error in TCP thread while binding: {e}")
            return
        while True:
            try:
                conn, _ = server_socket.accept()
                conn.close()
            except Exception as e:
                logging.error(f"Error in TCP thread: {e}")