package grpcclientapp;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import servicestubs.IntervalNumbers;
import servicestubs.IntNumber;
import servicestubs.NumbersServiceGrpc;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class PrimeClient {

    static void main(String[] args) throws InterruptedException {
        ManagedChannel channel = ManagedChannelBuilder
                .forAddress("localhost", 8000)
                .usePlaintext()
                .build();

        NumbersServiceGrpc.NumbersServiceStub asyncStub = NumbersServiceGrpc.newStub(channel);

        CountDownLatch latch = new CountDownLatch(5);

        callFindPrimes(asyncStub, 1, 100, latch);
        callFindPrimes(asyncStub, 101, 200, latch);
        callFindPrimes(asyncStub, 201, 300, latch);
        callFindPrimes(asyncStub, 301, 400, latch);
        callFindPrimes(asyncStub, 401, 500, latch);

        latch.await(60, TimeUnit.SECONDS);

        channel.shutdown();
        channel.awaitTermination(5, TimeUnit.SECONDS);
    }

    private static void callFindPrimes(NumbersServiceGrpc.NumbersServiceStub asyncStub,
                                       int start, int end,
                                       CountDownLatch latch) {

        IntervalNumbers request = IntervalNumbers.newBuilder()
                .setStart(start)
                .setEnd(end)
                .build();

        asyncStub.findPrimes(request, new StreamObserver<IntNumber>() {
            @Override
            public void onNext(IntNumber value) {
                System.out.println("Range [" + start + "," + end + "] -> " + value.getIntnumber());
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Error for range [" + start + "," + end + "]: " + t.getMessage());
                latch.countDown();
            }

            @Override
            public void onCompleted() {
                System.out.println("Completed range [" + start + "," + end + "]");
                latch.countDown();
            }
        });
    }
}