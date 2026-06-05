package anand.learn.service;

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
            public void onCompleted() {}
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
}
