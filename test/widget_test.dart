import 'package:flutter_test/flutter_test.dart';

import 'package:nats_location/main.dart';

void main() {
  testWidgets('App renders', (WidgetTester tester) async {
    await tester.pumpWidget(const NatsLocationApp());
    expect(find.text('NATS Location'), findsOneWidget);
  });
}
