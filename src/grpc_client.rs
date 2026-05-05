pub mod services {
    tonic::include_proto!("services");
}

use services::payment_service_client::PaymentServiceClient;
use services::transaction_service_client::TransactionServiceClient;
use services::{PaymentRequest, TransactionRequest};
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

    Ok(())
}