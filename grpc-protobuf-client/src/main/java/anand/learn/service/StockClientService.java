package anand.learn.service;

import anand.stock.grpc.OrderSummary;
import anand.stock.grpc.StockOrder;
import anand.stock.grpc.StockRequest;
import anand.stock.grpc.StockResponse;
import anand.stock.grpc.StockTradingServiceGrpc;
import io.grpc.stub.StreamObserver;
import org.springframework.grpc.client.GrpcChannelFactory;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

@Service
public class StockClientService {
    private final StockTradingServiceGrpc.StockTradingServiceStub stockTradingServiceStub;

    public StockClientService(GrpcChannelFactory grpcChannelFactory) {
        this.stockTradingServiceStub = StockTradingServiceGrpc.newStub(
                grpcChannelFactory.createChannel("stock-service")
        );
    }

    public StockResponse getStockPrice(String stockSymbol) throws Exception {
        StockRequest request = StockRequest.newBuilder().setStockSymbol(stockSymbol).build();
        CompletableFuture<StockResponse> future = new CompletableFuture<>();

        stockTradingServiceStub.getStockPrice(request, new StreamObserver<>() {
            @Override
            public void onNext(StockResponse value) {
                future.complete(value);
            }

            @Override
            public void onError(Throwable t) {
                future.completeExceptionally(t);
            }

            @Override
            public void onCompleted() {
            }
        });

        return future.get();
    }

    public void subscribeStockPrice(String stockSymbol) throws InterruptedException {
        StockRequest request = StockRequest.newBuilder().setStockSymbol(stockSymbol).build();
        CountDownLatch latch = new CountDownLatch(1);

        stockTradingServiceStub.subscribeStockPrice(request, new StreamObserver<>() {
            @Override
            public void onNext(StockResponse response) {
                System.out.printf(
                        "Stock update: symbol=%s, price=%.2f, timestamp=%s%n",
                        response.getStockSymbol(),
                        response.getPrice(),
                        response.getTimestamp()
                );
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Error receiving stock update: " + t.getMessage());
                latch.countDown();
            }

            @Override
            public void onCompleted() {
                latch.countDown();
            }
        });

        latch.await();
    }

    public void placeBulkOrder() {
        StreamObserver<OrderSummary> responseObserver = new StreamObserver<OrderSummary>() {

            @Override
            public void onNext(OrderSummary orderSummary) {
                System.out.println("Order Summary received from server :");
                System.out.println("Total Orders: " + orderSummary.getTotalOrders());
                System.out.println("Successful Orders :" + orderSummary.getSuccessCount());
                System.out.println("Total amount :" + orderSummary.getTotalAmount());
            }

            @Override
            public void onError(Throwable throwable) {
                System.out.println("Order summary received error from the server" + throwable.getMessage());
            }

            @Override
            public void onCompleted() {
                System.out.println("Stream completed, server is done sending summary");
            }
        };

        StreamObserver<StockOrder> requestObserver = stockTradingServiceStub.bulkStockOrder(responseObserver);
        // send multiple stream of stock order message/request
        try {
            requestObserver.onNext(StockOrder.newBuilder()
                    .setOrderId("1")
                    .setStockSymbol("GGL")
                    .setOrderType("BUY")
                    .setPrice(11.23)
                    .setQuantity(10)
                    .build());

            requestObserver.onNext(StockOrder.newBuilder()
                    .setOrderId("2")
                    .setStockSymbol("GGL")
                    .setOrderType("SELL")
                    .setPrice(15.23)
                    .setQuantity(5)
                    .build());

            requestObserver.onNext(StockOrder.newBuilder()
                    .setOrderId("3")
                    .setStockSymbol("LIC")
                    .setOrderType("SELL")
                    .setPrice(43.23)
                    .setQuantity(50)
                    .build());
            // done sending orders
            requestObserver.onCompleted();

        } catch (Exception e) {
            requestObserver.onError(e);
        }
    }
}
