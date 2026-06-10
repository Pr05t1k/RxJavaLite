import org.junit.jupiter.api.Test;
import rx.Observable;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class RxJavaBasicTest {

    @Test
    void testObservableCreation() {
        List<Integer> result = new ArrayList<>();

        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onNext(3);
            observer.onComplete();
        }).subscribe(result::add);

        assertEquals(List.of(1, 2, 3), result);
    }

    @Test
    void testJustMethod() {
        List<String> result = new ArrayList<>();

        Observable.just("A", "B", "C")
                .subscribe(result::add);

        assertEquals(List.of("A", "B", "C"), result);
    }

    @Test
    void testErrorHandling() {
        List<Integer> result = new ArrayList<>();
        Throwable[] error = new Throwable[1];

        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            throw new RuntimeException("Test error");
        }).subscribe(
                result::add,
                e -> error[0] = e,
                () -> {}
        );

        assertEquals(List.of(1), result);
        assertNotNull(error[0]);
        assertEquals("Test error", error[0].getMessage());
    }
}