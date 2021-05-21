##### Create connection between devices (@Retryable)
```java
void connectBluetoothDevice(BluetoothDevice bluetoothDevice, int maxAttempts = 3, int backoff = 10) {
    // do nothing, if already connected
    if (bluetoothDevice.isConnected()) {
        return;
    }
    // remove any prior connection observable
    connectBluetoothDeviceDisposable.clear();
    // try connection with backoff
    connectBluetoothDeviceDisposable.add(
        rxBluetooth.connectAsClient(bluetoothDevice, UUID.fromString(SPP_UUID))
            .observeOn(AndroidSchedulers.mainThread())
            .subscribeOn(Schedulers.io())
            .retryWhen(errorNotification/*IOException*/ ->
                  errorNotification/*Function<Flowable<Throwable>> errorNotification*/
                      .zipWith(Flowable.range(1, maxAttempts), Pair::new)
                      .flatMap((Function<Pair<Throwable, Integer>, Publisher<?>>) pair -> {
                          if (rxBluetooth.isBluetoothEnabled()) {
                              if (pair.second == maxAttempts) {
                                  return Flowable.error(new Exception("Max attempts reached"));
                              } else {
                                  return Flowable.timer(backoff, TimeUnit.SECONDS);
                              }
                          } else {
                              return Flowable.error(new Exception("Bluetooth is not enabled"));
                          }
                      })
             )
            .subscribe(
                bluetoothSocket -> {
                    // TODO: Observe string stream
                    // observeBluetoothSocket(bluetoothDevice, bluetoothSocket);
                }, throwable -> {
                    Timber.tag("RxBluetooth").e("connectBluetoothDevice.onError: %s", throwable.toString());
                }
            )
    );
}
```
