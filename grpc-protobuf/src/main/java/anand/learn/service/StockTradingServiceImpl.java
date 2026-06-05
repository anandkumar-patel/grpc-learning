package anand.learn.service;

import anand.learn.entity.Stock;
import anand.learn.repository.StockRepository;
import anand.stock.grpc.StockRequest;
import anand.stock.grpc.StockResponse;
import anand.stock.grpc.StockTradingServiceGrpc;
import io.grpc.stub.StreamObserver;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.grpc.server.service.GrpcService;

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
}
