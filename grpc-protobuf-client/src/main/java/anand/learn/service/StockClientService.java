package anand.learn.service;

import anand.stock.grpc.StockRequest;
import anand.stock.grpc.StockResponse;
import anand.stock.grpc.StockTradingServiceGrpc;
import org.springframework.grpc.client.GrpcChannelFactory;
import org.springframework.stereotype.Service;

import java.util.Iterator;

@Service
public class StockClientService {
    private final StockTradingServiceGrpc.StockTradingServiceBlockingStub serviceBlockingStub;

    public StockClientService(GrpcChannelFactory grpcChannelFactory) {
        this.serviceBlockingStub = StockTradingServiceGrpc.newBlockingStub(
                grpcChannelFactory.createChannel("stock-service")
        );
    }

    public StockResponse getStockPrice(String stockSymbol) {
        StockRequest request = StockRequest.newBuilder().setStockSymbol(stockSymbol).build();
        return serviceBlockingStub.getStockPrice(request);
    }

    public void subscribeStockPrice(String stockSymbol) {
        StockRequest request = StockRequest.newBuilder().setStockSymbol(stockSymbol).build();
        Iterator<StockResponse> responses = serviceBlockingStub.subscribeStockPrice(request);

        responses.forEachRemaining(response -> System.out.printf(
                "Stock update: symbol=%s, price=%.2f, timestamp=%s%n",
                response.getStockSymbol(),
                response.getPrice(),
                response.getTimestamp()
        ));
    }
}
