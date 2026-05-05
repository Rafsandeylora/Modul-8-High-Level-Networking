pub mod services {
    tonic::include_proto!("services");
}

use services::chat_service_client::ChatServiceClient;
use services::payment_service_client::PaymentServiceClient;
use services::transaction_service_client::TransactionServiceClient;
use services::{ChatMessage, PaymentRequest, TransactionRequest};
use tokio::io::{self, AsyncBufReadExt};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let channel = Channel::from_static("http://[::1]:50051")
        .connect()
        .await?;

    let mut payment_client = PaymentServiceClient::new(channel.clone());

    let payment_request = tonic::Request::new(PaymentRequest {
        user_id: "user_123".to_string(),
        amount: 150_000.0,
    });

    let payment_response = payment_client
        .process_payment(payment_request)
        .await?
        .into_inner();

    println!("Payment Response: {:?}", payment_response);

    let mut transaction_client = TransactionServiceClient::new(channel.clone());

    let transaction_request = tonic::Request::new(TransactionRequest {
        user_id: "user_123".to_string(),
    });

    let mut transaction_stream = transaction_client
        .get_transaction_history(transaction_request)
        .await?
        .into_inner();

    println!("Transaction History:");

    while let Some(transaction) = transaction_stream.message().await? {
        println!("Transaction: {:?}", transaction);
    }

    let mut chat_client = ChatServiceClient::new(channel);

    println!();
    println!("Chat Service is ready.");
    println!("Type a message and press Enter.");
    println!("Use Ctrl+C to stop the client.");

    let (tx, rx) = mpsc::channel(10);

    tokio::spawn(async move {
        let stdin = io::stdin();
        let mut reader = io::BufReader::new(stdin).lines();

        while let Ok(Some(line)) = reader.next_line().await {
            let line = line.trim().to_string();

            if line.is_empty() {
                continue;
            }

            let message = ChatMessage {
                user_id: "user_123".to_string(),
                message: line,
            };

            if tx.send(message).await.is_err() {
                eprintln!("Failed to send chat message to request stream.");
                break;
            }
        }
    });

    let request = tonic::Request::new(ReceiverStream::new(rx));

    let mut response_stream = chat_client.chat(request).await?.into_inner();

    while let Some(response) = response_stream.message().await? {
        println!("Server: {}", response.message);
    }

    Ok(())
}