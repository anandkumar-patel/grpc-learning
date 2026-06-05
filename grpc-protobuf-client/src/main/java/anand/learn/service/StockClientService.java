package anand.learn.service;

import anand.stock.grpc.StockRequest;
import anand.stock.grpc.StockResponse;
import anand.stock.grpc.StockTradingServiceGrpc;
import org.springframework.grpc.client.GrpcChannelFactory;
import org.springframework.stereotype.Service;

@Service
public class StockClientService {
    private final StockTradingServiceGrpc.StockTradingServiceBlockingStub serviceBlockingStub;

    public StockClientService(GrpcChannelFactory grpcChannelFactory) {
        this.serviceBlockingStub = StockTradingServiceGrpc.newBlockingStub(
                grpcChannelFactory.createChannel("stock-service"));
    }

    public StockResponse getStockPrice(String stockSymbol) {
        StockRequest request = StockRequest.newBuilder().setStockSymbol(stockSymbol).build();
        return serviceBlockingStub.getStockPrice(request);
    }
}
