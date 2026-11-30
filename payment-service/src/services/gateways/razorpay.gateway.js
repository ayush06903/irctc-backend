const Razorpay = require('razorpay');
const crypto = require('crypto');
const BaseGateway = require('./base.gateway');
const logger = require('../../config/logger');

     //WE CAN SEE KI RazorpayGateway basegateway abstract class ko inherit kr rha hai so bsegateway me declared saare methods ko razorpay gateway can define in its own way
     //can go to 15 hour 57 min for understandin why we create abstract class in basegateway.js
class RazorpayGateway extends BaseGateway {
     constructor(keyId, keySecret, webhookSecret) {
          super('razorpay');
          this.keyId = keyId;
          this.keySecret = keySecret;
          this.webhookSecret = webhookSecret;
          this.client = new Razorpay({
               key_id: keyId,
               key_secret: keySecret,
          });
     }

     async createOrder(amount, currency, receipt, notes = {}) {
          //since razorpay ko currency smallest unit me chahiye hoti hai
          const amountInPaise = Math.round(amount * 100);

          let order;
          try {
                             //ye method hmare razorpay payment gateway me order create krdegi
               order = await this.client.orders.create({
                    amount: amountInPaise,
                    currency,
                    receipt,
                    notes,
               });
          } catch (err) {
               // Razorpay SDK throws plain objects, not Error instances
               const description = err?.error?.description || err?.message || JSON.stringify(err);
               logger.error(`Razorpay createOrder failed: ${description}`);
               const { BadRequestError } = require('../../utils/error');
               throw new BadRequestError(`Payment gateway error: ${description}`, 'PAYMENT_GATEWAY_ERROR');
          }

          logger.info(`Razorpay order created: ${order.id}`, { receipt, amount });

          return {
               gatewayOrderId: order.id,
               amount: order.amount / 100,
               currency: order.currency,
               receipt: order.receipt,
               rawResponse: order,
          };
     }

     verifyPaymentSignature(orderId, paymentId, signature) {
          const body = `${orderId}|${paymentId}`;         //razorpay signature ko isi format me create krta hai so we create our signature in same format so that we can match them
          const expectedSignature = crypto          //ye hmari body ko signaure me convert krdega
               .createHmac('sha256', this.keySecret)
               .update(body)
               .digest('hex');

          // timingSafeEqual throws RangeError when the buffers differ in length, which
          // an attacker-supplied short/malformed signature trivially causes. A failed
          // verification is a rejection, not a crash — mirror verifyWebhookSignature.
          try {         //is try block me we are comparing dono signatures
                        //jo hmne upr create kara usko aur signature jo razorpay ne provide kara

                        //we use timingSafeEual and not === coz if we use === then when we compare 2 strings to attacker ye paa kr skta hai ki while comparing 2 strings kitni string match ho gyi to aisa krte krte attacker can reach upto correct signature
                        //we prevent this if we use .timingSafeEqual
               return crypto.timingSafeEqual(           //returns true if they both match
                    Buffer.from(expectedSignature, 'hex'),
                    Buffer.from(signature, 'hex')
               );
          } catch {
               return false;
          }
     }

     verifyWebhookSignature(rawBody, signature) {
          const body = typeof rawBody === 'string' ? rawBody : rawBody.toString('utf8');
          const expectedSignature = crypto
               .createHmac('sha256', this.webhookSecret)
               .update(body)
               .digest('hex');

          try {
               return crypto.timingSafeEqual(
                    Buffer.from(expectedSignature, 'hex'),
                    Buffer.from(signature, 'hex')
               );
          } catch {
               return false;
          }
     }

     async fetchPayment(paymentId) {
          const payment = await this.client.payments.fetch(paymentId);

          return {
               status: payment.status,
               amount: payment.amount / 100,
               method: payment.method,
               rawResponse: payment,
          };
     }

     async initiateRefund(paymentId, amount, notes = {}) {
          const amountInPaise = Math.round(amount * 100);

          const refund = await this.client.payments.refund(paymentId, {
               amount: amountInPaise,
               notes,
          });

          logger.info(`Razorpay refund initiated: ${refund.id}`, { paymentId, amount });

          return {
               gatewayRefundId: refund.id,
               status: refund.status,
               amount: refund.amount / 100,
               rawResponse: refund,
          };
     }

     async fetchRefund(paymentId, refundId) {
          const refund = await this.client.payments.fetchRefund(paymentId, refundId);

          return {
               status: refund.status,
               amount: refund.amount / 100,
               rawResponse: refund,
          };
     }
}

module.exports = RazorpayGateway;
