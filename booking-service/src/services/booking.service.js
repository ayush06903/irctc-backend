const prisma = require('../config/prisma');
const logger = require('../config/logger');
const { config } = require('../config');
const { inventoryClient, extractError: extractInventoryError } = require('./inventoryClient');
const { paymentClient, extractError: extractPaymentError } = require('./paymentClient');
const { userClient } = require('./userClient');
const { stationClient } = require('./stationClient');
const { acquireSeatLocks, releaseSeatLocks, forceReleaseSeatLocks } = require('../utils/distributedLock');
const saga = require('./saga.service');
const bookingProducer = require('../kafka/producer/booking.producer');
const { BadRequestError, NotFoundError, ConflictError, StaleStateError } = require('../utils/error');

// ─── Optimistic Lock Helper (CAS — Compare-And-Swap) ────────────────────────
// Atomically updates booking status ONLY IF the version hasn't changed since read.
// Returns the updated booking or throws StaleStateError if another process got there first.

const casUpdateBooking = async (bookingId, expectedVersion, data) => {
     const result = await prisma.booking.updateMany({
          where: { id: bookingId, version: expectedVersion },
          data: { ...data, version: { increment: 1 } },
     });

     if (result.count === 0) {
          throw new StaleStateError(
               `Booking ${bookingId} was modified by another process (expected version ${expectedVersion})`
          );
     }
};

// ─── Notification Enrichment Helpers ─────────────────────────────────────────
// Looks up user (and optionally stations) so booking events can carry email/firstName
// directly. Failures here must never break the booking workflow — log and return null.

const fetchUserForNotification = async (userId) => {
     try {
          const user = await userClient.getUserById(userId);
          return user ? { email: user.email, firstName: user.firstName } : {};
     } catch (err) {
          logger.warn('Failed to enrich booking event with user details', {
               userId,
               error: err.message,
          });
          return {};
     }
};

const fetchStationName = async (stationId) => {
     if (!stationId) return null;
     try {
          const station = await stationClient.getStationById(stationId);
          return station ? station.name : null;
     } catch (err) {
          // A 404 here is a wiring bug, not a transient failure — the enrichment is
          // best-effort, so it degrades silently and can go unnoticed for a long time.
          // Log it at error level so a broken internal route is actually visible.
          if (err.response?.status === 404) {
               logger.error('Station lookup returned 404 — internal route may be misconfigured', {
                    stationId,
                    url: err.config?.url,
               });
          } else {
               logger.warn('Failed to enrich booking event with station name', {
                    stationId,
                    error: err.message,
               });
          }
          return null;
     }
};

// ─── Idempotency Helpers ─────────────────────────────────────────────────────
// Claim-then-work, not check-then-work. The old version did a findUnique up front
// and the insert only at the very end, leaving the entire booking flow as a window
// in which two requests carrying the same key both saw "not seen yet" and both ran.
//
// Now the unique constraint on eventKey is what arbitrates, and it does so before
// any seats are held or any payment order is created.

// How long an IN_PROGRESS claim is honoured before it is treated as abandoned.
// Must comfortably exceed a worst-case createBooking (4 inter-service calls, each
// up to 3 retries) so we never steal a claim from a request that is still running.
const IDEMPOTENCY_CLAIM_TTL_MS = 2 * 60 * 1000;

/**
 * Take ownership of an idempotency key.
 * @returns {Promise<{claimed: true} | {replay: object}>}
 *          `replay` — the key is already COMPLETED; return this stored response.
 *          `claimed` — this caller now owns the key and must complete or release it.
 * @throws  {ConflictError} REQUEST_IN_PROGRESS — a live duplicate is mid-flight.
 */
const claimIdempotency = async (key) => {              //is function ka main aim is to check khi aisa to nhi ki jo kafka se inventory service ne event subscribe kara hai vo event ek baar phle perform hochuka hai by inventory service and inventory service ne ek hi event ko multiple baar subscribe kar lia ho
     try { 
                  //so this entry will only be created if that perticular event key is already not present in idempotencyRecord table and if the event key we are dealing with already has enry in our db then it will automatically give error coz it will be trying to break our unique constraint of our event key column of our db
          await prisma.idempotencyRecord.create({
               data: { eventKey: key, status: 'IN_PROGRESS' },
                                     //status in progress hai so hmm neeche check krenge ki khi is idempotency key ki entry phle se hi present to nhi hai agr hogi to is entry ko delete krdenge
          });
          return { claimed: true };
     } catch (error) {
          // P2002 = unique violation on eventKey. Anything else is a real failure.
          //since prisma db ki event key column ko hmne unique set kara hoga db create krte smay to agar hmm already present idempotency key ki entry phr se krne ki try krenge to error aa jayega coz it is breaking unique constraint of eventkey column
          if (error.code !== 'P2002') throw error;
                         //Prisma uses error code P2002 for a unique constraint violation.
     }

     //ye tabhi chlega incase hamara catch block execute hua hoga coz i has no returbn statement
     //agar try block me koi errror nhi aya hua hoga to ye neeche ka chlehga hi nhi coz try block me return statemnt hai 
     const existing = await prisma.idempotencyRecord.findUnique({ where: { eventKey: key } });          //as we know ki agara catch block chla hai to uske 2 hi reasons ho skte hhai 1->duplicate entry ka case
                                                                                                                                                                               //    2->koi random runtime error
                                                                                                                                                                               //to agar hmm assume kre ki errror deuplicate wale case ka hai to what we need to do is to return data correspondding to that eventkey that is already present in our db

     if (!existing) {
          // Raced against a release between our insert and our read — safe to retry.
                    /*Why could existing be null?

                    Imagine this sequence:
                    1. Request 1 tries to insert a record.
                    2. Its insertion fails because the key already exists.
                    3. Before Request 1 performs findUnique(), another process deletes/releases that record.
                    4. Request 1 now finds nothing.
                    Instead of assuming it can safely proceed, the function returns a conflict and asks the client to retry.*/ 
          throw new ConflictError(
               'Request is already being processed. Please retry.',
               'REQUEST_IN_PROGRESS'
          );
     }

     if (existing.status === 'COMPLETED') {
               /*Imagine:
               1. Request 1 successfully books seat S45.
               2. The booking response is stored in the idempotency record.
               3. The user doesn't receive the response because of a network issue.
               4. The user sends the same request again with booking-123.
               The function finds:
               eventKey	     status
               booking-123	COMPLETED

               Instead of executing the booking operation again, it returns the previously stored response. */
          logger.info(`Idempotent replay: ${key}`);
          return { replay: existing.response };
                       //this is also called IDEMPOTENCY REPLAY.. The caller can send the saved response to the client without creating another booking. 
     }

     //ab aisa hoskta hai ki user ne ek seat ki booking ki req phli baar bheji to upr ka phla wal try block chla aur is seat ki booking ki entry create hogyi idempotencyRecord table me kri with staus:IN_PROGRESS aur ye booking ka business logic perrform krne se phle koi server errror aa gya to hmare idempotencyRecord table me to is eventKey ki entry padi reh jayegi but actual operation nhi perform hoga aur jb bhi user nyi req bhejega to hmara server return krega ki is eventKey ke corresponding booking data already present hai assuming ki agar idempotencyRecord table me kisi eventKey ke corresponding data present hai to it means ki boooking complete hogyi hai
     const claimAgeMs = Date.now() - new Date(existing.updatedAt).getTime();      //yye batayega ki kitne time se ye record IN_PROGRESS state me pada hua hai in idempotencyRecord table

     //if the claim is fresh then reject duplicate req
     if (claimAgeMs < IDEMPOTENCY_CLAIM_TTL_MS) { 
          throw new ConflictError(
               'A request with this idempotencyKey is already in progress. Please retry shortly.',
               'REQUEST_IN_PROGRESS'
          );
     }

     // Abandoned claim — the owning process died mid-booking. Take it over, but only
     // if nobody else has touched the row since we read it (CAS on updatedAt), so two
     // simultaneous takeovers cannot both win.
     
     //so agar clainAgeMs bda hogya them idempotency key ke ttl se then we need to assume ki purai req crash hogyi and need to create new record in idempotencyRecord table
     const takeover = await prisma.idempotencyRecord.updateMany({
          where: { eventKey: key, status: 'IN_PROGRESS', updatedAt: existing.updatedAt },      //Update this record only if it still has the exact state that I previously observed.  
          data: { status: 'IN_PROGRESS', processedAt: new Date() },
     });

     if (takeover.count === 0) {
          throw new ConflictError(
               'A request with this idempotencyKey is already in progress. Please retry shortly.',
               'REQUEST_IN_PROGRESS'
          );
     }

     logger.warn(`Took over abandoned idempotency claim: ${key}`, { claimAgeMs });
     return { claimed: true };
};

const completeIdempotency = async (key, response) => {
     await prisma.idempotencyRecord.update({
          where: { eventKey: key },
          data: { status: 'COMPLETED', response },
     });
};

/**
 * Drop an unfinished claim so the caller can retry with the same key.
 * Only ever removes IN_PROGRESS rows — a COMPLETED response is never discarded.
 */
const releaseIdempotency = async (key) => {
     try {
          await prisma.idempotencyRecord.deleteMany({
               where: { eventKey: key, status: 'IN_PROGRESS' },
          });
     } catch (error) {
          // Non-fatal: the claim will age out via IDEMPOTENCY_CLAIM_TTL_MS.
          logger.warn(`Failed to release idempotency claim ${key}`, { error: error.message });
     }
};

// ─── Create Booking ──────────────────────────────────────────────────────────

// --- SEGMENT BOOKING: Added fromStationId, toStationId, fromSeq, toSeq params ---
const createBooking = async (userId, scheduleId, seatIds, passengers, idempotencyKey, fromStationId, toStationId, fromSeq, toSeq) => {
     // 1. Validate input
     if (!scheduleId || !seatIds || !Array.isArray(seatIds) || seatIds.length === 0) {
          throw new BadRequestError('scheduleId and seatIds (non-empty array) are required');
     }
     if (!passengers || !Array.isArray(passengers) || passengers.length === 0) {
          throw new BadRequestError('passengers (non-empty array) is required');
     }
     if (seatIds.length !== passengers.length) {
          //meaning ki agar hmne 5 seat book kri hai to hme backend pr 5 passengers ka data send krna pdega otherwise throw error
          throw new BadRequestError('Number of seats must match number of passengers');
     }
     if (!idempotencyKey) {
          throw new BadRequestError('idempotencyKey is required');
     }

     // --- SEGMENT BOOKING: Validate segment params if provided ---
     if (fromSeq && toSeq && fromSeq >= toSeq) {
          throw new BadRequestError('fromStation must come before toStation in route');
     }

     // 2. Claim the idempotency key BEFORE doing any work. A concurrent duplicate
     //    now loses here — on the unique constraint — instead of racing all the way
     //    through seat holds and payment-order creation alongside us.
     const idempotencyEventKey = `booking:${idempotencyKey}`;
     const claim = await claimIdempotency(idempotencyEventKey);
     if (claim.replay) return claim.replay;

     // From here on every exit path must either complete or release the claim.
     const sortedSeatIds = [...seatIds].sort(); // sorted: deadlock prevention for distributed locks
                                                //mtlb maan lo 2 users hai dono ko seat number 1 and 2 book krni hai user A ne seat 1 ko lock krdiya and user B ne seat 2 ko lock krdia ab user A wait krega user B to release lock on seat 2 and user B will wait for user A to release lock on use A-->to avoid this deadlock scenerio we islie hi hmne upr seatId ko sort krdia tha so that dono users phlle seat 1 lockkrne ki try ker phr seat 2 and so on
     let booking;
     let lockValue = null;

     try {
          // 3. Fetch schedule availability and seat details from inventory
          const availability = await inventoryClient.getAvailability(scheduleId);
                                                    //this getAvailability method is defined inside inventoryClient.js and this inventoryCLient.js ka getAvailability method sends http req to inventory service and then inventory service return the schedule ccorresponding to the scheduleId that we are passing 
          if (availability.status !== 'ACTIVE') {
               throw new BadRequestError('Schedule is not active');
          }

          // Prevent booking trains that have already departed
          if (new Date(availability.departureDate) < new Date()) {
               throw new BadRequestError('Cannot book a train that has already departed');
          }

          // --- SEGMENT BOOKING: Pass segment params to get segment-aware seat availability ---
          const seatData = await inventoryClient.getSeats(scheduleId, {           //ab hamara kaam hai to find seat availability and get seat data
                                              //ye  getSeats method is defined in inventoryClient.js aur ye getSeats method inventory service me http req bhejti haiaur inventory servic eme bhi we have defined a getSeats method and then inventory service is scheduleId ke correspondding available seats ko return krtii hai
               fromSeq: fromSeq || undefined,
               toSeq: toSeq || undefined,
          });
          //storing is seat ka data in map
          const seatMap = new Map(seatData.seats.map(s => [s.seatId, s]));

          //ab hamara next kaam hai to verify ki jo bhi seat data mila hai vo correct hai ki nhi aur user ne jo bhi seats select kri hai vo available hai ki nhi
          const bookingSeats = [];
          let totalAmount = 0;
          for (const seatId of seatIds) {       //didnot get this
               const seat = seatMap.get(seatId);
               if (!seat) {
                    throw new NotFoundError(`Seat ${seatId} not found in schedule`);
               }
               // --- SEGMENT BOOKING: Use segmentStatus when available for segment-aware validation ---
               //har seat ke lie we will have status and segment status agar kisi sea ka segment status undefines hai to iska mtlbb hai vo seat poori journey ke lie booked hai
               const isAvailable = (fromSeq && toSeq && seat.segmentStatus !== undefined)
                                                       //mtlb ye seat poori journey ke lie booked nhi hai 
                    ? seat.segmentStatus === 'AVAILABLE'//ye segmentStatus checks availablity of seat for the station that user has choosen(maan lo 1 o 7 station number hai and the user wants to book ticket from 2 to 5 station numbers so this will check weather the seat is empty for these stations)
                    : seat.status === 'AVAILABLE';     //ye seat.status checks availability of status for whole joourney from first station to last
               if (!isAvailable) {
                    throw new ConflictError(`Seat #${seat.seatNumber} is not available for this segment`, 'SEATS_UNAVAILABLE');
               }

               //hmm yha tak aa gye iska mtlb hai ki seats available hain
               bookingSeats.push(seat);
               totalAmount += seat.price;
          }

          // 4. Acquire Redis distributed locks (segment-aware keys for segment bookings)        
          const lockResult = await acquireSeatLocks(
                                   //this method is defined in utils folder
               scheduleId,
               sortedSeatIds,
               `pre-${Date.now()}`, // temporary ID before booking is created
               config.BOOKING_TTL_SECONDS,
               fromSeq,  // --- SEGMENT BOOKING: include in lock key
               toSeq     // --- SEGMENT BOOKING: include in lock key
          );   //ye jo aquireSeatLocks wala method hai ye atomic process hai mtlb agar hmm 5 seats pr lock laga rhe hai to agar unme se kisi ek pr bhi lock naa lag paya to kisi bhi seat pr lock nhi lagega

          if (!lockResult.acquired) {    //hmm lock isliye nhi lga paye coz kisi aur user ne jin seats ko hmm book krne ki koshish kr rhe hai unme se atleast kisi ek seat ki key ki entry redis me phle se exist krti hai(meaning atleast ek seat koi doosra user is already trying to book it and has put locck on that seat)
                                         //and as we know ki aquireSeatLocks ek atomic function hai to agar koi ek bhi seat pr lock aquire nhi hua to false ayega lockResult me aur ye block run krega
               throw new ConflictError(
                    'One or more seats are being booked by another user. Please try again.',
                    'SEATS_LOCKED'
               );
          }
          lockValue = lockResult.lockValue; //what is this line doing

          // 5. Create booking record in DB
          const lockExpiresAt = new Date(Date.now() + config.BOOKING_TTL_SECONDS * 1000);

          booking = await prisma.booking.create({
               data: {
                    userId,
                    scheduleId,
                    trainId: availability.trainId,
                    trainNumber: availability.trainNumber,
                    trainName: availability.trainName,
                    departureDate: new Date(availability.departureDate),
                    status: 'PENDING',
                    totalAmount,
                    seatCount: seatIds.length,
                    fromStationId: fromStationId || null,  // --- SEGMENT BOOKING
                    toStationId: toStationId || null,      // --- SEGMENT BOOKING
                    fromSeq: fromSeq || null,              // --- SEGMENT BOOKING
                    toSeq: toSeq || null,                  // --- SEGMENT BOOKING
                    idempotencyKey,
                    lockExpiresAt,
                    seats: {
                         create: bookingSeats.map((seat, index) => ({
                              seatId: seat.seatId,
                              seatNumber: seat.seatNumber,
                              seatType: seat.seatType,
                              price: seat.price,
                         })),
                    },
                    passengers: {
                         create: passengers.map((p, index) => ({
                              name: p.name,
                              age: p.age,
                              gender: p.gender,
                              seatId: seatIds[index] || null, // use original order to match user's intended seat assignment
                         })),
                    },
               },
               include: { seats: true, passengers: true },
          });

          // 6. Execute saga Step 1: Hold seats in inventory
          await saga.executeHoldSeats(booking, sortedSeatIds, config.LOCK_TTL_SECONDS, fromSeq, toSeq); // --- SEGMENT BOOKING

          // 7. Execute saga Step 2: jo bhi payment gateway we are using uska Create payment order
          const paymentOrder = await saga.executeCreatePayment(booking);

          // Refresh booking after updates
          booking = await prisma.booking.findUnique({
               where: { id: booking.id },
               include: { seats: true, passengers: true },
          });

          // 8. Build the response and mark the claim COMPLETED
          const response = {
               bookingId: booking.id,
               status: booking.status,
               totalAmount: booking.totalAmount,
               lockExpiresAt: booking.lockExpiresAt,
               seats: booking.seats.map(s => ({
                    seatId: s.seatId,
                    seatNumber: s.seatNumber,
                    seatType: s.seatType,
                    price: s.price,
               })),
               passengers: booking.passengers.map(p => ({
                    name: p.name,
                    age: p.age,
                    gender: p.gender,
               })),
               paymentOrder: {
                    paymentOrderId: paymentOrder.paymentOrderId,
                    gatewayOrderId: paymentOrder.gatewayOrderId,
                    amount: paymentOrder.amount,
                    currency: paymentOrder.currency,
                    keyId: paymentOrder.keyId,
               },
          };

          //now we neeed to create an entry of this in idempoencyRecord table so that age se is event ke lie req aye to jo already present result hai vhi return hojaye rather than creaing new entry in inventory service
          await completeIdempotency(idempotencyEventKey, response);

          return response;

     } catch (error) {
          // Compensate on failure
          logger.error(`Booking creation failed for user ${userId}`, { error: error.message });

          // Only roll back saga steps if a booking was actually created — i.e. if real
          // work happened downstream. Failures before that point (schedule inactive,
          // seat unavailable, lock contention) have nothing to compensate, and running
          // compensateAll for them would refund payments that never existed.

          if (booking) {         //checking ki kya booking table me entry ho payi thi ya nhi
               //agar booking create hogyi hai to we ca see ki boooking create krne ke baad ke steps saga steps hain
               //to agar booking create krne ke baad kch error face kara hai to pakka saga steps me kch dikkat ayi hogi
               await saga.compensateAll(booking, sortedSeatIds);
                                                //we passed sortedSeatId's coz jo seats lock hui hongi process me hmko unhe bhi unlock krna hai
               await prisma.booking.update({
                    where: { id: booking.id },
                    data: {
                         status: 'FAILED',
                         failureReason: error.response?.data?.message || error.message,
                    },
               });
          }

          // Release Redis locks (segment-aware). No-op when we never acquired them.
          //now we will release redis locks from locked seats
          await releaseSeatLocks(scheduleId, sortedSeatIds, lockValue, fromSeq, toSeq);

          // Free the key so the user can legitimately retry with the same idempotencyKey.
          await releaseIdempotency(idempotencyEventKey);

          throw error;
     }
};

// ─── Orphaned Payment Refund ─────────────────────────────────────────────────
// A payment can be captured AFTER the booking has already reached a terminal
// state — the classic case is a user completing checkout a few seconds after
// the expiry job released their seats (BOOKING_TTL_SECONDS elapsed).
//
// Ignoring that event means the gateway has the money, the user has no ticket,
// and nothing in the system will ever notice. Always refund instead.

const TERMINAL_STATUSES = ['EXPIRED', 'FAILED', 'CANCELLED'];

const refundOrphanedPayment = async (booking, gatewayPaymentId, amount) => {
     const refundAmount = typeof amount === 'number' && amount > 0 ? amount : booking.totalAmount;

     if (!booking.paymentOrderId) {
          logger.error(
               'CRITICAL: payment succeeded for a booking with no paymentOrderId — manual reconciliation required',
               { bookingId: booking.id, gatewayPaymentId, amount: refundAmount }
          );
          return;
     }

     // Record the intent before calling out, so a crash mid-refund is visible in the saga log.
     const sagaLog = await prisma.sagaLog.create({
          data: {
               bookingId: booking.id,
               step: 'CREATE_PAYMENT',
               status: 'COMPENSATING',
               request: {
                    reason: 'late_payment_refund',
                    bookingStatus: booking.status,
                    paymentOrderId: booking.paymentOrderId,
                    gatewayPaymentId,
                    amount: refundAmount,
               },
          },
     });

     try {
          // Dedicated idempotency key: independent of whatever compensation already ran
          // for this booking, and safe under Kafka redelivery.
          const result = await paymentClient.initiateRefund(
               booking.paymentOrderId,
               refundAmount,
               `late_payment_after_${booking.status.toLowerCase()}`,
               `${booking.id}-late-payment-refund`
          );

          await prisma.sagaLog.update({
               where: { id: sagaLog.id },
               data: { status: 'COMPENSATED', response: result },
          });

          logger.info(`Refunded late payment for ${booking.status} booking ${booking.id}`, {
               paymentOrderId: booking.paymentOrderId,
               amount: refundAmount,
          });

          // Tell the user their money is coming back — nothing else in the system will.
          try {
               const userInfo = await fetchUserForNotification(booking.userId);
               await bookingProducer.publishBookingCancelled({
                    bookingId: booking.id,
                    userId: booking.userId,
                    email: userInfo.email,
                    firstName: userInfo.firstName,
                    scheduleId: booking.scheduleId,
                    reason: 'late_payment_refunded',
                    refundAmount,
               });
          } catch (err) {
               logger.error('Failed to publish refund notification for late payment', {
                    bookingId: booking.id,
                    error: err.message,
               });
          }

          return result;

     } catch (error) {
          const errorMsg = extractPaymentError(error).message;

          await prisma.sagaLog.update({
               where: { id: sagaLog.id },
               data: { status: 'FAILED', error: errorMsg },
          });

          logger.error(
               'CRITICAL: failed to refund late payment — money captured with no ticket issued',
               {
                    bookingId: booking.id,
                    paymentOrderId: booking.paymentOrderId,
                    gatewayPaymentId,
                    amount: refundAmount,
                    error: errorMsg,
               }
          );

          // Rethrow so the consumer retries and, failing that, the message lands in the
          // DLQ. An unrefunded capture must never be swallowed.
          throw error;
     }
};

// ─── Handle Payment Success (Kafka consumer) ─────────────────────────────────

const handlePaymentSuccess = async (paymentOrderId, gatewayPaymentId, amount) => {
     const booking = await prisma.booking.findUnique({
          where: { paymentOrderId },
          include: { seats: true, passengers: true },
     });

     if (!booking) {
          logger.warn(`No booking found for paymentOrderId: ${paymentOrderId}`);
          return;
     }

     // Idempotent: already confirmed
     if (booking.status === 'CONFIRMED') {
          logger.info(`Booking ${booking.id} already confirmed`);
          return;
     }

     // Money was captured but the booking is already dead — refund it.
     if (TERMINAL_STATUSES.includes(booking.status)) {
          logger.warn(
               `Payment captured for booking ${booking.id} already in terminal status ${booking.status} — refunding`,
               { paymentOrderId, gatewayPaymentId }
          );
          await refundOrphanedPayment(booking, gatewayPaymentId, amount);
          return;
     }

     // CONFIRMING / CANCELLING are transient: another process owns this booking right
     // now and will resolve it (or the stuck-booking sweeper will). Don't interfere.
     if (booking.status !== 'PAYMENT_PENDING') {
          logger.warn(`Booking ${booking.id} in transient status ${booking.status} — leaving to the owning process`);
          return;
     }

     const seatIds = booking.seats.map(s => s.seatId).sort();

     try {
          // Atomically claim this booking — if expiry job or cancel already changed it, bail out
          await casUpdateBooking(booking.id, booking.version, { status: 'CONFIRMING' });

          // Execute saga Step 3: Confirm seats in inventory
          await saga.executeConfirmSeats(booking, seatIds, booking.fromSeq, booking.toSeq); // --- SEGMENT BOOKING

          // Final status update (version was already incremented by CAS above)
          await prisma.booking.updateMany({
               where: { id: booking.id, status: 'CONFIRMING' },
               data: { status: 'CONFIRMED', version: { increment: 1 } },
          });

          // Release Redis locks (segment-aware)
          await forceReleaseSeatLocks(booking.scheduleId, seatIds, booking.fromSeq, booking.toSeq);

          // Publish BOOKING_CONFIRMED (retried by producer — log but don't fail the booking)
          try {
               const [userInfo, fromStationName, toStationName] = await Promise.all([
                    fetchUserForNotification(booking.userId),
                    fetchStationName(booking.fromStationId),
                    fetchStationName(booking.toStationId),
               ]);

               await bookingProducer.publishBookingConfirmed({
                    bookingId: booking.id,
                    userId: booking.userId,
                    email: userInfo.email,
                    firstName: userInfo.firstName,
                    scheduleId: booking.scheduleId,
                    trainNumber: booking.trainNumber,
                    trainName: booking.trainName,
                    fromStationName,
                    toStationName,
                    departureDate: booking.departureDate,
                    seats: booking.seats.map(s => ({
                         seatNumber: s.seatNumber,
                         seatType: s.seatType,
                         price: s.price,
                    })),
                    passengers: booking.passengers.map(p => ({
                         name: p.name,
                         age: p.age,
                         gender: p.gender,
                    })),
                    totalAmount: booking.totalAmount,
               });
          } catch (err) {
               logger.error('CRITICAL: Failed to publish BOOKING_CONFIRMED after retries — notification/search may be stale', {
                    bookingId: booking.id,
                    error: err.message,
               });
          }

          logger.info(`Booking ${booking.id} confirmed successfully`);

     } catch (error) {
          // Another process claimed this booking between our read and our CAS. The common
          // case is the expiry job winning by milliseconds — which leaves the capture
          // orphaned exactly like the terminal-status branch above, so re-check and refund.
          if (error.code === 'STALE_STATE') {
               const fresh = await prisma.booking.findUnique({ where: { id: booking.id } });

               if (fresh && TERMINAL_STATUSES.includes(fresh.status)) {
                    logger.warn(
                         `Booking ${booking.id} moved to ${fresh.status} while confirming — refunding captured payment`,
                         { paymentOrderId, gatewayPaymentId }
                    );
                    await refundOrphanedPayment(fresh, gatewayPaymentId, amount);
                    return;
               }

               logger.info(`Booking ${booking.id} already handled by another process, skipping`);
               return;
          }

          logger.error(`Failed to confirm booking ${booking.id}`, { error: error.message });

          // Compensate: refund payment and release seats
          await saga.compensateAll(booking, seatIds);

          await prisma.booking.updateMany({
               where: { id: booking.id, status: { in: ['PAYMENT_PENDING', 'CONFIRMING'] } },
               data: {
                    status: 'FAILED',
                    failureReason: `confirm_failed: ${error.message}`,
                    version: { increment: 1 },
               },
          });

          await forceReleaseSeatLocks(booking.scheduleId, seatIds, booking.fromSeq, booking.toSeq);

          try {
               const userInfo = await fetchUserForNotification(booking.userId);
               await bookingProducer.publishBookingFailed({
                    bookingId: booking.id,
                    userId: booking.userId,
                    email: userInfo.email,
                    firstName: userInfo.firstName,
                    scheduleId: booking.scheduleId,
                    reason: 'confirm_seats_failed',
               });
          } catch (err) {
               logger.error('Failed to publish BOOKING_FAILED after retries', { bookingId: booking.id, error: err.message });
          }
     }
};

// ─── Handle Payment Failure (Kafka consumer) ─────────────────────────────────

const handlePaymentFailure = async (paymentOrderId, reason) => {
     const booking = await prisma.booking.findUnique({
          where: { paymentOrderId },
          include: { seats: true },
     });

     if (!booking) {
          logger.warn(`No booking found for paymentOrderId: ${paymentOrderId}`);
          return;
     }

     // Idempotent
     if (booking.status === 'FAILED' || booking.status === 'CANCELLED' || booking.status === 'EXPIRED') {
          logger.info(`Booking ${booking.id} already in terminal state: ${booking.status}`);
          return;
     }

     if (booking.status !== 'PAYMENT_PENDING') {
          logger.warn(`Booking ${booking.id} in unexpected status: ${booking.status}`);
          return;
     }

     const seatIds = booking.seats.map(s => s.seatId).sort();

     // Atomically claim this booking before compensating
     try {
          await casUpdateBooking(booking.id, booking.version, {
               status: 'FAILED',
               failureReason: reason || 'payment_failed',
          });
     } catch (error) {
          if (error.code === 'STALE_STATE') {
               logger.info(`Booking ${booking.id} already handled by another process, skipping`);
               return;
          }
          throw error;
     }

     // Compensate: release held seats
     await saga.compensateHoldSeats(booking, seatIds);

     // Release Redis locks (segment-aware)
     await forceReleaseSeatLocks(booking.scheduleId, seatIds, booking.fromSeq, booking.toSeq);

     // Publish BOOKING_FAILED
     try {
          const userInfo = await fetchUserForNotification(booking.userId);
          await bookingProducer.publishBookingFailed({
               bookingId: booking.id,
               userId: booking.userId,
               email: userInfo.email,
               firstName: userInfo.firstName,
               scheduleId: booking.scheduleId,
               reason: reason || 'payment_failed',
          });
     } catch (err) {
          logger.error('Failed to publish BOOKING_FAILED after retries', { bookingId: booking.id, error: err.message });
     }

     logger.info(`Booking ${booking.id} failed: ${reason}`);
};

// ─── Cancel Booking ──────────────────────────────────────────────────────────

const cancelBooking = async (bookingId, userId) => {
     const booking = await prisma.booking.findUnique({
          where: { id: bookingId },
          include: { seats: true },
     });

     if (!booking) {
          throw new NotFoundError('Booking not found');
     }

     if (booking.userId !== userId) {
          throw new NotFoundError('Booking not found');
     }

     if (['CANCELLED', 'CANCELLING', 'FAILED', 'EXPIRED', 'CONFIRMING'].includes(booking.status)) {
          throw new ConflictError(`Booking is already ${booking.status}`);
     }

     const seatIds = booking.seats.map(s => s.seatId).sort();
     let refundInitiated = false;

     // Atomically claim this booking — prevents race with payment webhook or expiry job
     try {
          await casUpdateBooking(booking.id, booking.version, {
               status: 'CANCELLING',
               failureReason: 'user_cancelled',
          });
     } catch (error) {
          if (error.code === 'STALE_STATE') {
               // Re-read to give user accurate error
               const fresh = await prisma.booking.findUnique({ where: { id: bookingId } });
               throw new ConflictError(
                    `Booking status changed to ${fresh?.status || 'unknown'} while cancelling. Please refresh.`
               );
          }
          throw error;
     }

     if (booking.status === 'CONFIRMED') {
          // Cancel confirmed booking: release seats + refund
          try {
               await inventoryClient.cancelBooking(booking.scheduleId, booking.id, booking.userId);
          } catch (error) {
               logger.error(`Failed to release seats in inventory for booking ${booking.id}`, {
                    error: error.message,
               });
               // Roll back from CANCELLING to CONFIRMED so the user can retry
               await prisma.booking.updateMany({
                    where: { id: booking.id, status: 'CANCELLING' },
                    data: {
                         status: 'CONFIRMED',
                         failureReason: null,
                         version: { increment: 1 },
                    },
               });
               throw error;
          }

          if (booking.paymentOrderId) {
               try {
                    const idempotencyKey = `${booking.id}-cancel-refund`;
                    await paymentClient.initiateRefund(
                         booking.paymentOrderId,
                         booking.totalAmount,
                         'user_cancelled',
                         idempotencyKey
                    );
                    refundInitiated = true;
               } catch (error) {
                    logger.error(`Failed to initiate refund for booking ${booking.id}`, {
                         error: error.message,
                    });
               }
          }
     } else if (['PENDING', 'PAYMENT_PENDING', 'SEATS_HELD'].includes(booking.status)) {
          // Release held seats.
          //
          // PENDING is included deliberately: the hold-seats saga step may have landed
          // in inventory even though the booking row had not been advanced yet. It used
          // to match neither branch, so the seats stayed LOCKED in the database until the
          // lock-expiry job swept them up to LOCK_TTL_SECONDS later. Unlocking seats that
          // were never held is a harmless no-op, so this is safe either way.
          try {
               // --- SEGMENT BOOKING: Pass segment params for accurate release ---
               await inventoryClient.releaseSeats(booking.scheduleId, seatIds, booking.userId, booking.fromSeq, booking.toSeq, booking.id);
          } catch (error) {
               logger.error(`Failed to release seats during cancel`, { error: error.message });
          }
     }

     // Final status (CANCELLING → CANCELLED)
     await prisma.booking.updateMany({
          where: { id: booking.id, status: 'CANCELLING' },
          data: {
               status: 'CANCELLED',
               version: { increment: 1 },
          },
     });

     // Release Redis locks (segment-aware)
     await forceReleaseSeatLocks(booking.scheduleId, seatIds, booking.fromSeq, booking.toSeq);

     // Publish BOOKING_CANCELLED
     try {
          const userInfo = await fetchUserForNotification(booking.userId);
          await bookingProducer.publishBookingCancelled({
               bookingId: booking.id,
               userId: booking.userId,
               email: userInfo.email,
               firstName: userInfo.firstName,
               scheduleId: booking.scheduleId,
               reason: 'user_cancelled',
               refundAmount: refundInitiated ? booking.totalAmount : 0,
          });
     } catch (err) {
          logger.error('Failed to publish BOOKING_CANCELLED after retries', { bookingId: booking.id, error: err.message });
     }

     logger.info(`Booking ${booking.id} cancelled by user ${userId}`);

     return {
          bookingId: booking.id,
          status: 'CANCELLED',
          refundInitiated,
     };
};

// ─── Get Booking ─────────────────────────────────────────────────────────────

const getBooking = async (bookingId, userId) => {
     const booking = await prisma.booking.findUnique({
          where: { id: bookingId },
          include: {
               seats: { orderBy: { seatNumber: 'asc' } },
               passengers: true,
          },
     });

     if (!booking || booking.userId !== userId) {
          throw new NotFoundError('Booking not found');
     }

     return {
          id: booking.id,
          status: booking.status,
          scheduleId: booking.scheduleId,
          trainId: booking.trainId,
          trainNumber: booking.trainNumber,
          trainName: booking.trainName,
          departureDate: booking.departureDate,
          totalAmount: booking.totalAmount,
          seatCount: booking.seatCount,
          fromStationId: booking.fromStationId,  // --- SEGMENT BOOKING
          toStationId: booking.toStationId,      // --- SEGMENT BOOKING
          fromSeq: booking.fromSeq,              // --- SEGMENT BOOKING
          toSeq: booking.toSeq,                  // --- SEGMENT BOOKING
          paymentOrderId: booking.paymentOrderId,
          lockExpiresAt: booking.lockExpiresAt,
          failureReason: booking.failureReason,
          seats: booking.seats.map(s => ({
               seatId: s.seatId,
               seatNumber: s.seatNumber,
               seatType: s.seatType,
               price: s.price,
          })),
          passengers: booking.passengers.map(p => ({
               id: p.id,
               name: p.name,
               age: p.age,
               gender: p.gender,
               seatId: p.seatId,
          })),
          createdAt: booking.createdAt,
          updatedAt: booking.updatedAt,
     };
};

// ─── Get User Bookings ───────────────────────────────────────────────────────

const getUserBookings = async (userId, { status, page = 1, limit = 10 } = {}) => {
     const skip = (page - 1) * limit;
     const where = { userId };
     if (status) where.status = status.toUpperCase();

     const [bookings, total] = await Promise.all([
          prisma.booking.findMany({
               where,
               include: {
                    seats: { orderBy: { seatNumber: 'asc' } },
                    passengers: true,
               },
               orderBy: { createdAt: 'desc' },
               skip,
               take: limit,
          }),
          prisma.booking.count({ where }),
     ]);

     return {
          bookings: bookings.map(b => ({
               id: b.id,
               status: b.status,
               scheduleId: b.scheduleId,
               trainNumber: b.trainNumber,
               trainName: b.trainName,
               departureDate: b.departureDate,
               totalAmount: b.totalAmount,
               seatCount: b.seatCount,
               fromStationId: b.fromStationId,  // --- SEGMENT BOOKING
               toStationId: b.toStationId,      // --- SEGMENT BOOKING
               fromSeq: b.fromSeq,              // --- SEGMENT BOOKING
               toSeq: b.toSeq,                  // --- SEGMENT BOOKING
               seats: b.seats.map(s => ({
                    seatId: s.seatId,
                    seatNumber: s.seatNumber,
                    seatType: s.seatType,
                    price: s.price,
               })),
               passengers: b.passengers.map(p => ({
                    name: p.name,
                    age: p.age,
                    gender: p.gender,
               })),
               createdAt: b.createdAt,
          })),
          pagination: {
               page,
               limit,
               total,
               totalPages: Math.ceil(total / limit),
          },
     };
};

// ─── Verify Payment (client-side verification after Razorpay checkout) ───────

const verifyPayment = async (bookingId, userId, razorpayPaymentId, razorpaySignature) => {
     const booking = await prisma.booking.findUnique({
          where: { id: bookingId },
     });

     if (!booking || booking.userId !== userId) {
          throw new NotFoundError('Booking not found');
     }

     if (!booking.paymentOrderId) {
          throw new BadRequestError('Booking has no payment order');
     }

     if (booking.status === 'CONFIRMED') {
          return { bookingId: booking.id, status: 'CONFIRMED', message: 'Already confirmed' };
     }

     if (booking.status !== 'PAYMENT_PENDING') {
          // The user paid, but the booking died first (usually expiry). We refuse to
          // capture here; if the gateway captured anyway, the payment.success consumer
          // refunds it. Say so, rather than leaving them wondering about their money.
          if (TERMINAL_STATUSES.includes(booking.status)) {
               throw new ConflictError(
                    `This booking is ${booking.status.toLowerCase()} and can no longer be confirmed. ` +
                    `If your payment went through, it will be refunded automatically.`,
                    'BOOKING_NOT_PAYABLE'
               );
          }
          throw new ConflictError(`Booking is in ${booking.status} status, cannot verify payment`);
     }

     // Call payment service to verify and capture
     const result = await paymentClient.verifyPayment(
          booking.paymentOrderId,
          razorpayPaymentId,
          razorpaySignature
     );

     logger.info(`Payment verified for booking ${bookingId}`, { result });

     return {
          bookingId: booking.id,
          paymentStatus: result.status,
     };
};

// ─── Handle Schedule Cancelled (Kafka consumer) ─────────────────────────────
// When a schedule is cancelled, all active bookings on that schedule must be
// failed/cancelled so users aren't left with stranded tickets.

const handleScheduleCancelled = async (scheduleId) => {
     if (!scheduleId) {
          logger.warn('handleScheduleCancelled called without scheduleId');
          return;
     }

     const activeBookings = await prisma.booking.findMany({
          where: {
               scheduleId,
               status: { in: ['PENDING', 'SEATS_HELD', 'PAYMENT_PENDING', 'CONFIRMED'] },
          },
          include: { seats: true },
     });

     if (activeBookings.length === 0) {
          logger.info(`No active bookings to cancel for schedule ${scheduleId}`);
          return;
     }

     logger.info(`Cancelling ${activeBookings.length} active booking(s) due to schedule cancellation`, { scheduleId });

     for (const booking of activeBookings) {
          try {
               // CAS: claim ownership of this booking transition
               const claimed = await prisma.booking.updateMany({
                    where: {
                         id: booking.id,
                         version: booking.version,
                         status: { in: ['PENDING', 'SEATS_HELD', 'PAYMENT_PENDING', 'CONFIRMED'] },
                    },
                    data: {
                         status: 'CANCELLED',
                         failureReason: 'schedule_cancelled',
                         version: { increment: 1 },
                    },
               });

               if (claimed.count === 0) {
                    logger.info(`Booking ${booking.id} already handled, skipping schedule-cancel`);
                    continue;
               }

               const seatIds = booking.seats.map(s => s.seatId).sort();

               // Release Redis locks if any are still held
               await forceReleaseSeatLocks(booking.scheduleId, seatIds, booking.fromSeq, booking.toSeq);

               // Initiate refund for confirmed bookings that had payment
               if (booking.status === 'CONFIRMED' && booking.paymentOrderId) {
                    try {
                         const idempotencyKey = `${booking.id}-schedule-cancel-refund`;
                         await paymentClient.initiateRefund(
                              booking.paymentOrderId,
                              booking.totalAmount,
                              'schedule_cancelled',
                              idempotencyKey
                         );
                    } catch (refundErr) {
                         logger.error(`Failed to initiate refund for booking ${booking.id} during schedule cancellation`, {
                              error: refundErr.message,
                         });
                    }
               }

               // Publish BOOKING_CANCELLED event
               try {
                    const userInfo = await fetchUserForNotification(booking.userId);
                    await bookingProducer.publishBookingCancelled({
                         bookingId: booking.id,
                         userId: booking.userId,
                         email: userInfo.email,
                         firstName: userInfo.firstName,
                         scheduleId: booking.scheduleId,
                         reason: 'schedule_cancelled',
                         refundAmount: booking.status === 'CONFIRMED' ? booking.totalAmount : 0,
                    });
               } catch (err) {
                    logger.error('Failed to publish BOOKING_CANCELLED for schedule cancellation', {
                         bookingId: booking.id,
                         error: err.message,
                    });
               }

               logger.info(`Booking ${booking.id} cancelled due to schedule cancellation`);
          } catch (error) {
               logger.error(`Failed to cancel booking ${booking.id} during schedule cancellation`, {
                    error: error.message,
               });
          }
     }
};

// ─── Stuck Booking Recovery ──────────────────────────────────────────────────
// CONFIRMING and CANCELLING are transient states with no timeout. If the process
// dies mid-saga the booking used to sit in one of them forever: the expiry job only
// scans PENDING/SEATS_HELD/PAYMENT_PENDING, and cancelBooking treats CONFIRMING as
// terminal and refuses to touch it. The seats stay locked, the payment stays
// captured, and no ticket is ever issued.
//
// The SagaLog has always recorded exactly what we need to finish the job. This reads
// it and resumes. Re-driving forward is safe because the inventory mutations are now
// idempotent (see inventoryClient — every call carries a stable key).

// A retried saga step writes a NEW log row, so a booking can have several rows for
// the same step. Only the most recent one describes the current state — an older
// COMPLETED row sitting behind a newer COMPENSATED one must not read as "still held".
const hasCompletedStep = async (bookingId, step) => {
     const log = await prisma.sagaLog.findFirst({
          where: { bookingId, step, status: { in: ['COMPLETED', 'COMPENSATED'] } },
          orderBy: { createdAt: 'desc' },
     });
     return log?.status === 'COMPLETED';
};

const recoverConfirming = async (booking, seatIds) => {
     // Was the inventory confirm already applied?
     let seatsConfirmed = await hasCompletedStep(booking.id, 'CONFIRM_SEATS');

     if (!seatsConfirmed) {
          // Unknown — the process may have died mid-call. Re-drive it; the operation is
          // idempotent, so this either applies it or replays the original result.
          try {
               await saga.executeConfirmSeats(booking, seatIds, booking.fromSeq, booking.toSeq);
               seatsConfirmed = true;
          } catch (error) {
               logger.error(`Recovery: could not confirm seats for stuck booking ${booking.id}`, {
                    error: error.message,
               });
          }
     }

     if (seatsConfirmed) {
          const finished = await prisma.booking.updateMany({
               where: { id: booking.id, status: 'CONFIRMING' },
               data: { status: 'CONFIRMED', version: { increment: 1 } },
          });

          if (finished.count === 0) return; // someone else finished it first

          await forceReleaseSeatLocks(booking.scheduleId, seatIds, booking.fromSeq, booking.toSeq);

          try {
               const [userInfo, fromStationName, toStationName] = await Promise.all([
                    fetchUserForNotification(booking.userId),
                    fetchStationName(booking.fromStationId),
                    fetchStationName(booking.toStationId),
               ]);

               await bookingProducer.publishBookingConfirmed({
                    bookingId: booking.id,
                    userId: booking.userId,
                    email: userInfo.email,
                    firstName: userInfo.firstName,
                    scheduleId: booking.scheduleId,
                    trainNumber: booking.trainNumber,
                    trainName: booking.trainName,
                    fromStationName,
                    toStationName,
                    departureDate: booking.departureDate,
                    seats: booking.seats.map(s => ({
                         seatNumber: s.seatNumber,
                         seatType: s.seatType,
                         price: s.price,
                    })),
                    totalAmount: booking.totalAmount,
               });
          } catch (err) {
               logger.error('Recovery: failed to publish BOOKING_CONFIRMED', {
                    bookingId: booking.id,
                    error: err.message,
               });
          }

          logger.info(`Recovered stuck CONFIRMING booking ${booking.id} → CONFIRMED`);
          return;
     }

     // Could not confirm — roll the whole saga back, refunding the captured payment.
     await saga.compensateAll(booking, seatIds);

     await prisma.booking.updateMany({
          where: { id: booking.id, status: 'CONFIRMING' },
          data: {
               status: 'FAILED',
               failureReason: 'stuck_confirming_recovered',
               version: { increment: 1 },
          },
     });

     await forceReleaseSeatLocks(booking.scheduleId, seatIds, booking.fromSeq, booking.toSeq);

     try {
          const userInfo = await fetchUserForNotification(booking.userId);
          await bookingProducer.publishBookingFailed({
               bookingId: booking.id,
               userId: booking.userId,
               email: userInfo.email,
               firstName: userInfo.firstName,
               scheduleId: booking.scheduleId,
               reason: 'confirm_seats_failed',
          });
     } catch (err) {
          logger.error('Recovery: failed to publish BOOKING_FAILED', {
               bookingId: booking.id,
               error: err.message,
          });
     }

     logger.warn(`Recovered stuck CONFIRMING booking ${booking.id} → FAILED (compensated)`);
};

const recoverCancelling = async (booking, seatIds) => {
     // The saga log tells us whether the seats were ever actually booked, which decides
     // whether this is a cancel-a-confirmed-booking or a release-a-hold.
     const wasConfirmed = await hasCompletedStep(booking.id, 'CONFIRM_SEATS');
     let refundInitiated = false;

     try {
          if (wasConfirmed) {
               await inventoryClient.cancelBooking(booking.scheduleId, booking.id, booking.userId);

               if (booking.paymentOrderId) {
                    try {
                         await paymentClient.initiateRefund(
                              booking.paymentOrderId,
                              booking.totalAmount,
                              'user_cancelled',
                              `${booking.id}-cancel-refund`
                         );
                         refundInitiated = true;
                    } catch (error) {
                         logger.error(`Recovery: refund failed for stuck booking ${booking.id}`, {
                              error: extractPaymentError(error).message,
                         });
                    }
               }
          } else {
               await inventoryClient.releaseSeats(
                    booking.scheduleId, seatIds, booking.userId, booking.fromSeq, booking.toSeq, booking.id
               );
          }
     } catch (error) {
          // Leave it CANCELLING so the next sweep retries rather than reporting a
          // cancellation whose seats are still held.
          logger.error(`Recovery: could not release inventory for stuck booking ${booking.id} — will retry`, {
               error: error.message,
          });
          return;
     }

     const finished = await prisma.booking.updateMany({
          where: { id: booking.id, status: 'CANCELLING' },
          data: { status: 'CANCELLED', version: { increment: 1 } },
     });

     if (finished.count === 0) return;

     await forceReleaseSeatLocks(booking.scheduleId, seatIds, booking.fromSeq, booking.toSeq);

     try {
          const userInfo = await fetchUserForNotification(booking.userId);
          await bookingProducer.publishBookingCancelled({
               bookingId: booking.id,
               userId: booking.userId,
               email: userInfo.email,
               firstName: userInfo.firstName,
               scheduleId: booking.scheduleId,
               reason: 'user_cancelled',
               refundAmount: refundInitiated ? booking.totalAmount : 0,
          });
     } catch (err) {
          logger.error('Recovery: failed to publish BOOKING_CANCELLED', {
               bookingId: booking.id,
               error: err.message,
          });
     }

     logger.info(`Recovered stuck CANCELLING booking ${booking.id} → CANCELLED`);
};

/**
 * Resume a booking abandoned in a transient state.
 * Safe to call repeatedly: every terminal write is status-guarded, so a booking
 * another process already finished is left alone.
 */
const recoverStuckBooking = async (booking) => {
     const seatIds = booking.seats.map(s => s.seatId).sort();

     logger.warn(`Recovering booking ${booking.id} stuck in ${booking.status}`, {
          stuckSinceMs: Date.now() - new Date(booking.updatedAt).getTime(),
     });

     if (booking.status === 'CONFIRMING') return recoverConfirming(booking, seatIds);
     if (booking.status === 'CANCELLING') return recoverCancelling(booking, seatIds);
};

module.exports = {
     createBooking,
     handlePaymentSuccess,
     handlePaymentFailure,
     handleScheduleCancelled,
     cancelBooking,
     getBooking,
     getUserBookings,
     verifyPayment,
     recoverStuckBooking,
};
