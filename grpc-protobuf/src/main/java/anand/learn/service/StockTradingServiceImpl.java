package anand.learn.service;

import anand.learn.entity.Stock;
import anand.learn.repository.StockRepository;
import anand.stock.grpc.*;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.grpc.server.service.GrpcService;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Random;
import java.util.concurrent.TimeUnit;

@GrpcService
public class StockTradingServiceImpl extends StockTradingServiceGrpc.StockTradingServiceImplBase {
    private final StockRepository stockRepository;

    @Autowired
    public StockTradingServiceImpl(StockRepository stockRepository) {
        this.stockRepository = stockRepository;
    }

    @Override
    public void getStockPrice(StockRequest request, StreamObserver<StockResponse> responseObserver) {
        String stockSymbol = request.getStockSymbol();
        Stock stockEntity = stockRepository.findByStockSymbol(stockSymbol);
        StockResponse response = StockResponse.newBuilder()
                .setStockSymbol(stockSymbol)
                .setPrice(stockEntity.getPrice())
                .setTimestamp(stockEntity.getLastUpdated().toString())
                .build();
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void subscribeStockPrice(StockRequest request, StreamObserver<StockResponse> responseObserver) {
        String stockSymbol = request.getStockSymbol();
        Random random = new Random();
        try {
            for (int i = 0; i < 10; i++) {
                if (isClientCancelled(responseObserver)) {
                    return;
                }
                StockResponse response = StockResponse.newBuilder()
                        .setStockSymbol(stockSymbol)
                        .setPrice(random.nextDouble(200))
                        .setTimestamp(Instant.now().toString())
                        .build();
                responseObserver.onNext(response);
                TimeUnit.SECONDS.sleep(1);
            }
            responseObserver.onCompleted();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            notifyError(responseObserver, Status.CANCELLED
                    .withDescription("Stock price subscription interrupted")
                    .withCause(e)
                    .asRuntimeException());
        } catch (Exception e) {
            notifyError(responseObserver, Status.INTERNAL
                    .withDescription("Failed to stream stock prices")
                    .withCause(e)
                    .asRuntimeException());
        }
    }

    private boolean isClientCancelled(StreamObserver<StockResponse> responseObserver) {
        return responseObserver instanceof ServerCallStreamObserver<StockResponse> serverObserver
                && serverObserver.isCancelled();
    }

    private void notifyError(StreamObserver<StockResponse> responseObserver, RuntimeException exception) {
        if (!isClientCancelled(responseObserver)) {
            responseObserver.onError(exception);
        }
    }

    @Override
    public StreamObserver<StockOrder> bulkStockOrder(StreamObserver<OrderSummary> responseObserver) {
        return new StreamObserver<StockOrder>() {
            private int totalOrders = 0;
            private double totalAmount = 0;
            private int successCount = 0;
            @Override
            public void onNext(StockOrder stockOrder) {
                totalOrders++;
                totalAmount += stockOrder.getPrice()*stockOrder.getQuantity();
                successCount++;
                System.out.println("Received Order : "+stockOrder);
            }

            @Override
            public void onError(Throwable throwable) {
                System.out.println("Server is unable to process the request, " + throwable.getMessage());
            }

            @Override
            public void onCompleted() {
                OrderSummary summary = OrderSummary.newBuilder()
                        .setTotalOrders(totalOrders)
                        .setSuccessCount(successCount)
                        .setTotalAmount(totalAmount)
                        .build();
                responseObserver.onNext(summary);
                responseObserver.onCompleted();
            }
        };
    }

    @Override
    public StreamObserver<StockOrder> liveTrading(StreamObserver<TradingStatus> responseObserver) {
        return new StreamObserver<>() {
            @Override
            public void onNext(StockOrder stockOrder) {
                System.out.println("Received Order :"+stockOrder);
                String status = "EXECUTED";
                String message = "Order placed successfully...";
                if (stockOrder.getQuantity()<=0) {
                    status = "FAILED";
                    message = "Invalid quantity";
                }

                TradingStatus tradingStatus = TradingStatus.newBuilder()
                        .setOrderId(stockOrder.getOrderId())
                        .setMessage(message)
                        .setStatus(status)
                        .setTimestamp(LocalDateTime.now().format(DateTimeFormatter.ISO_DATE_TIME))
                        .build();
                responseObserver.onNext(tradingStatus);
            }

            @Override
            public void onError(Throwable throwable) {
                System.out.println("Server is unable to process the request, " + throwable.getMessage());
            }

            @Override
            public void onCompleted() {
                responseObserver.onCompleted();
            }
        };
    }
}
