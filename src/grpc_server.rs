use tokio::sync::mpsc;
use tokio::time::{sleep, Duration};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{transport::Server, Request, Response, Status};

pub mod services {
    tonic::include_proto!("services");
}

use services::chat_service_server::{ChatService, ChatServiceServer};
use services::payment_service_server::{PaymentService, PaymentServiceServer};
use services::transaction_service_server::{TransactionService, TransactionServiceServer};
use services::{
    ChatMessage, PaymentRequest, PaymentResponse, TransactionRequest,
    TransactionResponse,
};

#[derive(Default)]
pub struct MyPaymentService {}

#[tonic::async_trait]
impl PaymentService for MyPaymentService {
    async fn process_payment(
        &self,
        request: Request<PaymentRequest>,
    ) -> Result<Response<PaymentResponse>, Status> {
        let payment = request.into_inner();

        println!(
            "Received payment request: user_id={}, amount={}",
            payment.user_id, payment.amount
        );

        let reply = PaymentResponse {
            success: true,
            message: format!(
                "Payment of {:.2} for user {} processed successfully.",
                payment.amount, payment.user_id
            ),
        };

        Ok(Response::new(reply))
    }
}

#[derive(Default)]
pub struct MyTransactionService {}

#[tonic::async_trait]
impl TransactionService for MyTransactionService {
    type GetTransactionHistoryStream =
        ReceiverStream<Result<TransactionResponse, Status>>;

    async fn get_transaction_history(
        &self,
        request: Request<TransactionRequest>,
    ) -> Result<Response<Self::GetTransactionHistoryStream>, Status> {
        let request = request.into_inner();
        let user_id = request.user_id;

        println!(
            "Received transaction history request for user_id={}",
            user_id
        );

        let (tx, rx) = mpsc::channel(4);

        tokio::spawn(async move {
            for i in 1..=30 {
                let transaction = TransactionResponse {
                    transaction_id: format!("TX-{}-{:03}", user_id, i),
                    amount: (i as f64) * 10_000.0,
                    timestamp: format!("2026-05-04T10:{:02}:00Z", i % 60),
                };

                if tx.send(Ok(transaction)).await.is_err() {
                    eprintln!("Client disconnected from transaction stream.");
                    break;
                }

                if i % 10 == 0 {
                    sleep(Duration::from_millis(500)).await;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[derive(Default)]
pub struct MyChatService {}

#[tonic::async_trait]
impl ChatService for MyChatService {
    type ChatStream = ReceiverStream<Result<ChatMessage, Status>>;

    async fn chat(
        &self,
        request: Request<tonic::Streaming<ChatMessage>>,
    ) -> Result<Response<Self::ChatStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(10);

        tokio::spawn(async move {
            while let Some(message) = inbound.message().await.unwrap_or_else(|error| {
                eprintln!("Error while receiving chat message: {}", error);
                None
            }) {
                println!(
                    "Received chat message from {}: {}",
                    message.user_id, message.message
                );

                let reply = ChatMessage {
                    user_id: "server".to_string(),
                    message: format!(
                        "Server received your message, {}: {}",
                        message.user_id, message.message
                    ),
                };

                if tx.send(Ok(reply)).await.is_err() {
                    eprintln!("Client disconnected from chat stream.");
                    break;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "[::1]:50051".parse()?;

    let payment_service = MyPaymentService::default();
    let transaction_service = MyTransactionService::default();
    let chat_service = MyChatService::default();

    println!("gRPC server listening on {}", addr);

    Server::builder()
        .add_service(PaymentServiceServer::new(payment_service))
        .add_service(TransactionServiceServer::new(transaction_service))
        .add_service(ChatServiceServer::new(chat_service))
        .serve(addr)
        .await?;

    Ok(())
}